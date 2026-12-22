package com.xayah.core.network.io

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

class UploadStallWatchdogTest {

    @Test
    fun inFlightScheduledTickStoppedBeforeEvaluateNeverTrips() {
        val clockCalls = AtomicInteger(0)
        val providerCalls = AtomicInteger(0)
        val tickInProvider = CountDownLatch(1)
        val allowTickContinue = CountDownLatch(1)
        val tripCount = AtomicInteger(0)

        val watchdog = UploadStallWatchdog(
            windowMs = 1_000L,
            checkIntervalMs = 50L,
            minBytesPerSec = 32L * 1024L,
            // Call 1 (start anchor) = 1_000_000L; Call 2+ (in-flight tick) = 1_010_000L (> windowMs).
            clockMs = { if (clockCalls.incrementAndGet() == 1) 1_000_000L else 1_010_000L },
            onTrip = { tripCount.incrementAndGet() },
        )

        try {
            watchdog.start {
                if (providerCalls.incrementAndGet() == 2) {
                    // Scheduled tick already passed `if (!running.get())` and read clockMs().
                    tickInProvider.countDown()
                    allowTickContinue.await(5, TimeUnit.SECONDS)
                }
                0L
            }

            assertTrue("Expected scheduled tick to enter bytesWrittenProvider", tickInProvider.await(5, TimeUnit.SECONDS))

            // Stop while the tick is in-flight right before evaluateInternal().
            watchdog.stop()
            assertFalse(watchdog.isRunning)

            // Let the in-flight tick resume into evaluateInternal().
            allowTickContinue.countDown()

            // Wait deterministically for the single-threaded shared scheduler to finish the released tick.
            val drainCalls = AtomicInteger(0)
            val schedulerDrained = CountDownLatch(1)
            val drainWatchdog = UploadStallWatchdog(checkIntervalMs = 50L)
            try {
                drainWatchdog.start {
                    if (drainCalls.incrementAndGet() >= 2) {
                        schedulerDrained.countDown()
                    }
                    0L
                }
                assertTrue(
                    "Expected shared scheduler to finish the released tick",
                    schedulerDrained.await(5, TimeUnit.SECONDS),
                )
            } finally {
                drainWatchdog.stop()
            }

            assertEquals("Stopped watchdog must never invoke onTrip from an in-flight tick", 0, tripCount.get())
            assertFalse(watchdog.isTripped)
            assertNull(watchdog.tripReason)
        } finally {
            allowTickContinue.countDown()
            watchdog.stop()
        }
    }

    @Test
    fun evaluatePausedBeforeLockNeverTripsAfterStop() {
        val enteredRateLimit = CountDownLatch(1)
        val allowProceed = CountDownLatch(1)
        val blockNextRateLimit = AtomicBoolean(false)
        val tripCount = AtomicInteger(0)

        val watchdog = UploadStallWatchdog(
            windowMs = 1_000L,
            minBytesPerSec = 32L * 1024L,
            activeRateLimitProvider = {
                if (blockNextRateLimit.get()) {
                    enteredRateLimit.countDown()
                    allowProceed.await(5, TimeUnit.SECONDS)
                }
                0L
            },
            onTrip = { tripCount.incrementAndGet() },
        )

        // Seed anchor sample
        assertFalse(watchdog.evaluate(1_000L, 0L))

        blockNextRateLimit.set(true)
        val evalResult = AtomicBoolean(true)
        val worker = Thread {
            evalResult.set(watchdog.evaluate(5_000L, 0L))
        }.apply { isDaemon = true; start() }

        try {
            assertTrue("Expected evaluate() to reach activeRateLimitProvider", enteredRateLimit.await(5, TimeUnit.SECONDS))
            watchdog.stop()
            allowProceed.countDown()
            worker.join(5_000L)
            assertFalse("Evaluate thread should finish cleanly", worker.isAlive)

            assertFalse("evaluate() must return false when stopped before acquiring lock", evalResult.get())
            assertEquals(0, tripCount.get())
            assertFalse(watchdog.isTripped)
            assertFalse(watchdog.isRunning)
        } finally {
            allowProceed.countDown()
            watchdog.stop()
            worker.join(2_000L)
        }
    }

    @Test
    fun stopWaitsForInFlightOnTripBeforeReturning() {
        val inOnTrip = CountDownLatch(1)
        val releaseOnTrip = CountDownLatch(1)
        val stopReturned = CountDownLatch(1)
        val tripCount = AtomicInteger(0)

        val watchdog = UploadStallWatchdog(
            windowMs = 1_000L,
            minBytesPerSec = 32L * 1024L,
            onTrip = {
                tripCount.incrementAndGet()
                inOnTrip.countDown()
                releaseOnTrip.await(5, TimeUnit.SECONDS)
            },
        )

        assertFalse(watchdog.evaluate(0L, 0L))

        val evaluator = Thread {
            watchdog.evaluate(5_000L, 0L)
        }.apply { isDaemon = true; start() }

        var stopper: Thread? = null
        try {
            assertTrue("Expected evaluate() to enter onTrip()", inOnTrip.await(5, TimeUnit.SECONDS))

            stopper = Thread {
                watchdog.stop()
                stopReturned.countDown()
            }.apply { isDaemon = true; start() }

            assertFalse(
                "stop() must wait for an in-flight onTrip() critical section instead of returning early",
                stopReturned.await(100L, TimeUnit.MILLISECONDS),
            )

            releaseOnTrip.countDown()
            assertTrue("stop() should return once onTrip() finishes", stopReturned.await(5, TimeUnit.SECONDS))
            evaluator.join(5_000L)
            assertFalse(evaluator.isAlive)

            assertEquals(1, tripCount.get())
            assertTrue(watchdog.isTripped)
            assertFalse(watchdog.isRunning)
            assertNotNull(watchdog.tripReason)
            assertFalse(watchdog.evaluate(10_000L, 0L))
            assertEquals(1, tripCount.get())
        } finally {
            releaseOnTrip.countDown()
            evaluator.join(2_000L)
            stopper?.join(2_000L)
        }
    }

    @Test
    fun reentrantStopInsideOnTripDoesNotDeadlock() {
        val tripCount = AtomicInteger(0)
        lateinit var watchdog: UploadStallWatchdog
        watchdog = UploadStallWatchdog(
            windowMs = 1_000L,
            minBytesPerSec = 32L * 1024L,
            onTrip = {
                watchdog.stop()
                tripCount.incrementAndGet()
            },
        )

        assertFalse(watchdog.evaluate(0L, 0L))

        val trippedResult = AtomicBoolean(false)
        val worker = Thread {
            trippedResult.set(watchdog.evaluate(5_000L, 0L))
        }.apply { isDaemon = true; start() }

        worker.join(5_000L)
        assertFalse("Reentrant stop() inside onTrip() must not deadlock", worker.isAlive)
        assertTrue(trippedResult.get())
        assertEquals(1, tripCount.get())
        assertTrue(watchdog.isTripped)
        assertFalse(watchdog.isRunning)
        assertNotNull(watchdog.tripReason)
    }

    @Test
    fun concurrentEvaluateAndStopStressNeverInvokesOnTripAfterStopReturns() {
        val pool = Executors.newFixedThreadPool(2)
        try {
            repeat(500) { iter ->
                val stopReturned = AtomicBoolean(false)
                val lateTripDetected = AtomicBoolean(false)
                val tripCount = AtomicInteger(0)

                val watchdog = UploadStallWatchdog(
                    windowMs = 1_000L,
                    minBytesPerSec = 32L * 1024L,
                    onTrip = {
                        tripCount.incrementAndGet()
                        if (stopReturned.get()) {
                            lateTripDetected.set(true)
                        }
                        Thread.yield()
                        if (stopReturned.get()) {
                            lateTripDetected.set(true)
                        }
                    },
                )
                assertFalse(watchdog.evaluate(0L, 0L))

                val barrier = CyclicBarrier(2)
                val evalFuture = pool.submit {
                    barrier.await(5, TimeUnit.SECONDS)
                    watchdog.evaluate(5_000L, 0L)
                }
                val stopFuture = pool.submit {
                    barrier.await(5, TimeUnit.SECONDS)
                    watchdog.stop()
                    stopReturned.set(true)
                }

                evalFuture.get(5, TimeUnit.SECONDS)
                stopFuture.get(5, TimeUnit.SECONDS)

                assertFalse("Iteration $iter: onTrip() fired after stop() returned", lateTripDetected.get())
                assertTrue("Iteration $iter: onTrip() must fire at most once", tripCount.get() <= 1)
                val tripsAfterStop = tripCount.get()
                assertFalse("Iteration $iter: post-stop evaluate() must never trip", watchdog.evaluate(10_000L, 0L))
                assertEquals(tripsAfterStop, tripCount.get())
            }
        } finally {
            pool.shutdownNow()
        }
    }

    @Test
    fun staleScheduledTickFromPreviousStartSessionCannotTripRestartedWatchdog() {
        val clockCalls = AtomicInteger(0)
        val session1Calls = AtomicInteger(0)
        val tick1Paused = CountDownLatch(1)
        val releaseTick1 = CountDownLatch(1)
        val tripCount = AtomicInteger(0)

        val watchdog = UploadStallWatchdog(
            windowMs = 10_000L,
            checkIntervalMs = 50L,
            minBytesPerSec = 32L * 1024L,
            // Call 1 (session 1 anchor) = 0L; Call 2 (stale tick 1) = 200_000L; Call 3+ (session 2) = 100_000L.
            clockMs = {
                when (clockCalls.incrementAndGet()) {
                    1 -> 0L
                    2 -> 200_000L
                    else -> 100_000L
                }
            },
            onTrip = { tripCount.incrementAndGet() },
        )

        try {
            // Session 1 starts at t = 0
            watchdog.start {
                if (session1Calls.incrementAndGet() == 2) {
                    // Tick 1 already sampled clock = 200_000L; pause before evaluateInternal().
                    tick1Paused.countDown()
                    releaseTick1.await(5, TimeUnit.SECONDS)
                }
                0L
            }

            assertTrue("Expected session 1 tick to enter provider", tick1Paused.await(5, TimeUnit.SECONDS))

            // Stop session 1 and restart session 2 anchored at t = 100_000L.
            val session2Calls = AtomicInteger(0)
            val session2TickObserved = CountDownLatch(1)
            watchdog.stop()
            watchdog.start {
                if (session2Calls.incrementAndGet() >= 2) {
                    session2TickObserved.countDown()
                }
                0L
            }

            // Release stale tick 1 (carrying now = 200_000L, bytes = 0L from generation 1).
            releaseTick1.countDown()
            assertTrue(
                "Expected session 2 tick to run after stale tick 1 completed",
                session2TickObserved.await(5, TimeUnit.SECONDS),
            )
            watchdog.stop()

            assertEquals("Stale tick from previous session must not trip restarted watchdog", 0, tripCount.get())
            assertFalse(watchdog.isTripped)
        } finally {
            releaseTick1.countDown()
            watchdog.stop()
        }
    }

    @Test
    fun startCalledTwiceIsIdempotentAndRestartResetsTrippedState() {
        val secondProviderCalls = AtomicInteger(0)
        val tripCount = AtomicInteger(0)
        val watchdog = UploadStallWatchdog(
            windowMs = 1_000L,
            checkIntervalMs = 60_000L,
            minBytesPerSec = 32L * 1024L,
            clockMs = { 10_000L },
            onTrip = { tripCount.incrementAndGet() },
        )

        try {
            watchdog.start { 0L }
            assertTrue(watchdog.isRunning)

            // Duplicate start while already running must be a no-op.
            watchdog.start {
                secondProviderCalls.incrementAndGet()
                0L
            }
            assertEquals("Duplicate start() must not invoke second bytesWrittenProvider", 0, secondProviderCalls.get())

            // Trip session 1 deterministically.
            assertTrue(watchdog.evaluate(15_000L, 0L))
            assertTrue(watchdog.isTripped)
            assertFalse(watchdog.isRunning)
            assertNotNull(watchdog.tripReason)
            assertEquals(1, tripCount.get())

            // Restarting after trip/stop must cleanly reset tripped/stopped/reason state.
            watchdog.start { 0L }
            assertTrue(watchdog.isRunning)
            assertFalse(watchdog.isTripped)
            assertNull(watchdog.tripReason)

            assertFalse(watchdog.evaluate(10_500L, 0L))
            assertTrue(watchdog.evaluate(15_000L, 0L))
            assertEquals(2, tripCount.get())
            assertTrue(watchdog.isTripped)
        } finally {
            watchdog.stop()
        }
    }

    @Test
    fun exceptionInsideOnTripStillMarksTrippedStopsWatchdogAndReleasesLock() {
        val tripCount = AtomicInteger(0)
        val watchdog = UploadStallWatchdog(
            windowMs = 1_000L,
            checkIntervalMs = 60_000L,
            minBytesPerSec = 32L * 1024L,
            clockMs = { 0L },
            onTrip = {
                tripCount.incrementAndGet()
                throw IllegalStateException("simulated onTrip failure")
            },
        )

        try {
            watchdog.start { 0L }
            val ex = assertThrows(IllegalStateException::class.java) {
                watchdog.evaluate(5_000L, 0L)
            }
            assertEquals("simulated onTrip failure", ex.message)
            assertEquals(1, tripCount.get())
            assertTrue(watchdog.isTripped)
            assertFalse(watchdog.isRunning)
            assertNotNull(watchdog.tripReason)

            // Lock must be released and subsequent stop()/evaluate() must remain safe and never re-trip.
            watchdog.stop()
            assertFalse(watchdog.evaluate(10_000L, 0L))
            assertEquals(1, tripCount.get())
        } finally {
            watchdog.stop()
        }
    }

    @Test
    fun exceptionInsideScheduledOnTripDoesNotBreakSharedScheduler() {
        val clockCalls = AtomicInteger(0)
        val tripCount = AtomicInteger(0)
        val onTripEntered = CountDownLatch(1)
        val watchdog = UploadStallWatchdog(
            windowMs = 1_000L,
            checkIntervalMs = 50L,
            minBytesPerSec = 32L * 1024L,
            clockMs = { if (clockCalls.incrementAndGet() == 1) 1_000L else 10_000L },
            onTrip = {
                tripCount.incrementAndGet()
                onTripEntered.countDown()
                throw RuntimeException("simulated scheduled onTrip failure")
            },
        )

        val healthCalls = AtomicInteger(0)
        val schedulerHealthy = CountDownLatch(1)
        val healthWatchdog = UploadStallWatchdog(checkIntervalMs = 50L)
        try {
            watchdog.start { 0L }
            assertTrue("Expected scheduled tick to invoke onTrip", onTripEntered.await(5, TimeUnit.SECONDS))

            // Drain/verify the single-threaded shared scheduler is still alive after onTrip threw.
            healthWatchdog.start {
                if (healthCalls.incrementAndGet() >= 2) {
                    schedulerHealthy.countDown()
                }
                0L
            }
            assertTrue(
                "Shared scheduler must remain healthy after an onTrip exception",
                schedulerHealthy.await(5, TimeUnit.SECONDS),
            )

            assertEquals(1, tripCount.get())
            assertTrue(watchdog.isTripped)
            assertFalse(watchdog.isRunning)
            assertNotNull(watchdog.tripReason)
        } finally {
            healthWatchdog.stop()
            watchdog.stop()
        }
    }

    @Test
    fun repeatedStopBeforeAndAfterStartIsIdempotent() {
        val tripCount = AtomicInteger(0)
        val watchdog = UploadStallWatchdog(
            windowMs = 1_000L,
            checkIntervalMs = 60_000L,
            minBytesPerSec = 32L * 1024L,
            clockMs = { 0L },
            onTrip = { tripCount.incrementAndGet() },
        )

        // Repeated stop() before start() must leave watchdog disarmed.
        watchdog.stop()
        watchdog.stop()
        assertFalse(watchdog.isRunning)
        assertFalse(watchdog.evaluate(0L, 0L))
        assertFalse(watchdog.evaluate(5_000L, 0L))
        assertEquals(0, tripCount.get())

        // Start then repeated stop() must cleanly disarm and never trip.
        watchdog.start { 0L }
        assertTrue(watchdog.isRunning)
        watchdog.stop()
        watchdog.stop()
        assertFalse(watchdog.isRunning)
        assertFalse(watchdog.isTripped)
        assertFalse(watchdog.evaluate(5_000L, 0L))
        assertEquals(0, tripCount.get())
    }

    @Test
    fun monotonicClockWorksWithNegativeTimestamps() {
        val tripCount = AtomicInteger(0)
        val watchdog = UploadStallWatchdog(
            windowMs = 90_000L,
            checkIntervalMs = 60_000L,
            minBytesPerSec = 32L * 1024L,
            clockMs = { -5_000_000L },
            onTrip = { tripCount.incrementAndGet() },
        )

        var now = -5_000_000L
        assertFalse(watchdog.evaluate(now, 0L))
        // Healthy 400 KiB/s across negative monotonic timestamps must not trip
        repeat(10) {
            now += 10_000L
            assertFalse(watchdog.evaluate(now, (it + 1) * 4_096_000L))
        }
        assertEquals(0, tripCount.get())

        // Zero progress for 80s still averages ~45.5 KiB/s (>= 32 KiB/s); 90s drops to 0 B/s and must trip
        val frozenBytes = 10 * 4_096_000L
        repeat(8) {
            now += 10_000L
            assertFalse(watchdog.evaluate(now, frozenBytes))
        }
        now += 10_000L
        assertTrue(watchdog.evaluate(now, frozenBytes))
        assertEquals(1, tripCount.get())
        assertTrue(watchdog.isTripped)
    }

    @Test
    fun effectiveMinBytesPerSecNeverExceedsLowActiveRateLimit() {
        var activeLimit = 1_536L * 1024L // default 1.5 MiB/s
        val watchdog = UploadStallWatchdog(
            minBytesPerSec = 32L * 1024L,
            activeRateLimitProvider = { activeLimit },
        )
        assertEquals(32L * 1024L, watchdog.effectiveMinBytesPerSec())

        activeLimit = 16L * 1024L // 16 KiB/s -> quarter is 4 KiB/s
        assertEquals(4L * 1024L, watchdog.effectiveMinBytesPerSec())

        activeLimit = 2L * 1024L // 2 KiB/s (< 4 KiB/s absolute floor) -> must stay <= activeLimit (1 KiB/s)
        val lowFloor = watchdog.effectiveMinBytesPerSec()
        assertEquals(1_024L, lowFloor)
        assertTrue("Watchdog floor ($lowFloor) must never exceed active rate limit ($activeLimit)", lowFloor < activeLimit)
    }
}
