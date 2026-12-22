package com.xayah.core.service.packages.backup

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

class QuiescenceLeaseHeartbeatTest {
    @Test
    fun heartbeatRenewsLeasePeriodicallyAndStopsCleanly() = runBlocking {
        val renewals = AtomicInteger(0)
        val handle = QuiescenceLeaseHeartbeat.start(
            parentContext = coroutineContext,
            intervalMs = 25L,
            dispatcher = coroutineContext,
        ) {
            renewals.incrementAndGet()
        }
        assertTrue(handle.isActive)
        delay(110L)
        handle.stop()
        assertFalse(handle.isActive)
        val countAtStop = renewals.get()
        assertTrue("Expected at least 3 periodic lease renewals, got $countAtStop", countAtStop >= 3)
        delay(80L)
        assertEquals("No renewals should occur after stop()", countAtStop, renewals.get())
    }

    @Test
    fun heartbeatStopsGracefullyOnRenewalFailureWithoutCrashingParent() = runBlocking {
        val renewals = AtomicInteger(0)
        val recordedError = AtomicReference<Throwable?>(null)
        val handle = QuiescenceLeaseHeartbeat.start(
            parentContext = coroutineContext,
            intervalMs = 20L,
            dispatcher = coroutineContext,
            onError = { recordedError.set(it) },
        ) {
            if (renewals.incrementAndGet() == 2) {
                throw IllegalStateException("Backup guard was lost")
            }
        }
        delay(120L)
        assertTrue("Parent coroutine must remain active after heartbeat failure", isActive)
        assertFalse("Heartbeat must exit loop after renewal failure", handle.isActive)
        assertEquals(2, renewals.get())
        assertEquals("Backup guard was lost", recordedError.get()?.message)
        handle.stop()
    }

    @Test
    fun heartbeatCancelsAutomaticallyWhenParentScopeCancels() = runBlocking {
        val renewals = AtomicInteger(0)
        val cancelledSeen = AtomicInteger(0)
        val parentJob = SupervisorJob()
        val parentScope = CoroutineScope(coroutineContext + parentJob)
        val handle = QuiescenceLeaseHeartbeat.start(
            parentContext = parentScope.coroutineContext,
            intervalMs = 20L,
            dispatcher = coroutineContext,
        ) {
            try {
                renewals.incrementAndGet()
                delay(500L)
            } catch (e: CancellationException) {
                cancelledSeen.incrementAndGet()
                throw e
            }
        }
        delay(45L)
        parentScope.cancel()
        delay(40L)
        assertFalse("Heartbeat must stop when parent scope cancels", handle.isActive)
        assertTrue("Expected at least one renewal start", renewals.get() >= 1)
        assertEquals(1, cancelledSeen.get())
    }

    @Test
    fun heartbeatRetriesTransientErrorsAndRecoversWhileStoppingOnRepeatedFailures() = runBlocking {
        val attempts = AtomicInteger(0)
        val errors = AtomicInteger(0)
        val handle = QuiescenceLeaseHeartbeat.start(
            parentContext = coroutineContext,
            intervalMs = 25L,
            errorRetryDelayMs = 15L,
            maxConsecutiveErrors = 3,
            dispatcher = coroutineContext,
            onError = { errors.incrementAndGet() },
        ) {
            val n = attempts.incrementAndGet()
            if (n <= 2) {
                throw java.io.IOException("transient binder hiccup #$n")
            }
        }
        delay(120L)
        assertTrue("Heartbeat must recover and stay active after transient errors", handle.isActive)
        assertEquals(2, errors.get())
        assertTrue("Expected recovery renewals after transient errors, got ${attempts.get()}", attempts.get() >= 4)
        handle.stop()
    }

    @Test
    fun heartbeatStopDoesNotHangIndefinitelyWhenRenewalBlocks() = runBlocking {
        val started = AtomicInteger(0)
        val handle = QuiescenceLeaseHeartbeat.start(
            parentContext = coroutineContext,
            intervalMs = 15L,
            stopTimeoutMs = 60L,
            dispatcher = kotlinx.coroutines.Dispatchers.IO,
        ) {
            started.incrementAndGet()
            // Simulate non-cancellable blocking Binder IPC
            try {
                Thread.sleep(2_000L)
            } catch (_: InterruptedException) {
                // ignore
            }
        }
        delay(45L)
        assertTrue(started.get() >= 1)
        val t0 = System.nanoTime()
        handle.stop()
        val elapsedMs = (System.nanoTime() - t0) / 1_000_000L
        assertTrue("stop() must return bounded by stopTimeoutMs, actual=${elapsedMs}ms", elapsedMs < 500L)
    }

    @Test
    fun heartbeatDefaultToleranceSurvivesMoreThanThreeTransientErrors() = runBlocking {
        val attempts = AtomicInteger(0)
        val errors = AtomicInteger(0)
        val handle = QuiescenceLeaseHeartbeat.start(
            parentContext = coroutineContext,
            intervalMs = 15L,
            errorRetryDelayMs = 10L,
            dispatcher = coroutineContext,
            onError = { errors.incrementAndGet() },
        ) {
            val n = attempts.incrementAndGet()
            if (n <= 5) {
                throw java.io.IOException("transient binder glitch #$n")
            }
        }
        delay(160L)
        assertTrue("Default heartbeat tolerance must survive 5 transient errors and recover", handle.isActive)
        assertEquals(5, errors.get())
        assertTrue("Expected successful renewals after recovery, got ${attempts.get()}", attempts.get() >= 7)
        handle.stop()
    }
}
