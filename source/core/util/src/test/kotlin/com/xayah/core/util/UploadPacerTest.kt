package com.xayah.core.util

import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

class UploadPacerTest {

    @Test
    fun defaultConfigIsLosslessWithZeroDelayAndUnlimitedRate() {
        val sleeps = mutableListOf<Long>()
        val pacer = UploadPacer(
            baseInterPartDelayMs = 0L,
            jitterUnitRandom = { 0.0 },
            sleeper = { sleeps += it },
        )

        assertEquals(0L, pacer.paceBeforeNextPart(0))
        assertEquals(0L, pacer.paceBeforeNextPart(1))
        pacer.acquireRateTokens(256 * 1024)
        assertTrue(sleeps.isEmpty())
        assertEquals(0L, pacer.currentRateLimitBytesPerSec())
    }

    @Test
    fun configurableBaseIntervalPacesOnlyNonFirstPartsWithJitter() {
        val sleeps = mutableListOf<Long>()
        var jitter = 0.5 // +10% with 0.2 jitterRatio
        val pacer = UploadPacer(
            baseInterPartDelayMs = 5_000L,
            jitterRatio = 0.2,
            jitterUnitRandom = { jitter },
            sleeper = { sleeps += it },
        )

        assertEquals(0L, pacer.paceBeforeNextPart(0))
        assertEquals(5_500L, pacer.paceBeforeNextPart(1))
        jitter = -1.0 // -20%
        assertEquals(4_000L, pacer.paceBeforeNextPart(2))
        assertEquals(listOf(5_500L, 4_000L), sleeps)
    }

    @Test
    fun rateLimitSignalsApplyAimdBackoffAndConsecutiveSuccessesRecover() {
        val sleeps = mutableListOf<Long>()
        val pacer = UploadPacer(
            baseInterPartDelayMs = 2_000L,
            recoverySuccessThreshold = 5,
            jitterUnitRandom = { 0.0 },
            sleeper = { sleeps += it },
        )

        // Observe ~10 MiB/s throughput on part 0.
        pacer.onPartSuccess(bytes = 10L * 1024L * 1024L, elapsedMs = 1_000L)
        assertEquals(10L * 1024L * 1024L, pacer.snapshot().lastObservedBytesPerSec)

        // First 418/429 signal: delay jumps to 10s, rate halves to 5 MiB/s.
        val afterFirst = pacer.onRateLimitSignal(418)
        assertEquals(10_000L, afterFirst.currentInterPartDelayMs)
        assertEquals(5L * 1024L * 1024L, afterFirst.currentRateLimitBytesPerSec)

        // Second 429 signal: delay jumps to 30s, rate halves to 2.5 MiB/s.
        val afterSecond = pacer.onRateLimitSignal(429)
        assertEquals(30_000L, afterSecond.currentInterPartDelayMs)
        assertEquals(2_560L * 1024L, afterSecond.currentRateLimitBytesPerSec)

        // Third 503 signal: delay caps at 60s, rate floors at 1.5 MiB/s.
        val afterThird = pacer.onRateLimitSignal(503)
        assertEquals(60_000L, afterThird.currentInterPartDelayMs)
        assertEquals(UploadPacer.DEFAULT_MIN_RATE_LIMIT_BYTES_PER_SEC, afterThird.currentRateLimitBytesPerSec)

        // 4 successes are not enough for recovery.
        repeat(4) { pacer.onPartSuccess(10L * 1024L * 1024L, 2_000L) }
        assertEquals(60_000L, pacer.snapshot().currentInterPartDelayMs)

        // 5th consecutive success reduces delay (60s -> 45s) and increases rate (+20%).
        val afterRecovery = pacer.onPartSuccess(10L * 1024L * 1024L, 2_000L)
        assertEquals(45_000L, afterRecovery.currentInterPartDelayMs)
        assertTrue(afterRecovery.currentRateLimitBytesPerSec > UploadPacer.DEFAULT_MIN_RATE_LIMIT_BYTES_PER_SEC)

        // Repeated recovery windows eventually converge back to baseInterPartDelayMs (2s) and unlimited rate (0).
        repeat(100) { pacer.onPartSuccess(10L * 1024L * 1024L, 1_000L) }
        val fullyRecovered = pacer.snapshot()
        assertEquals(2_000L, fullyRecovered.currentInterPartDelayMs)
        assertEquals(0L, fullyRecovered.currentRateLimitBytesPerSec)
    }

    @Test
    fun transientErrorsOnlyThrottleAfterConsecutiveThreshold() {
        val pacer = UploadPacer(
            baseInterPartDelayMs = 0L,
            consecutiveTransientThreshold = 2,
            jitterUnitRandom = { 0.0 },
            sleeper = {},
        )

        val first = pacer.onTransientFailureSignal()
        assertEquals(0L, first.currentInterPartDelayMs)
        assertEquals(0L, first.currentRateLimitBytesPerSec)

        val second = pacer.onTransientFailureSignal()
        assertEquals(5_000L, second.currentInterPartDelayMs)
        assertTrue(second.currentRateLimitBytesPerSec > 0L)

        // A success resets consecutive transient error count.
        pacer.onPartSuccess(2L * 1024L * 1024L, 500L)
        assertEquals(0, pacer.snapshot().consecutiveTransientErrors)
    }

    @Test
    fun stallSignalImmediatelyThrottlesAndStepsDelayOnFirstOccurrence() {
        val pacer = UploadPacer(
            baseInterPartDelayMs = 0L,
            consecutiveTransientThreshold = 2,
            jitterUnitRandom = { 0.0 },
            sleeper = {},
        )
        // Observe ~8 MiB/s throughput on prior parts
        pacer.onPartSuccess(bytes = 8L * 1024L * 1024L, elapsedMs = 1_000L)
        assertEquals(0L, pacer.currentRateLimitBytesPerSec())

        // Very first write-phase stall immediately halves rate (~4 MiB/s) and steps inter-part delay (5s)
        val afterFirstStall = pacer.onStallSignal()
        assertEquals(5_000L, afterFirstStall.currentInterPartDelayMs)
        assertEquals(4L * 1024L * 1024L, afterFirstStall.currentRateLimitBytesPerSec)

        // Second stall cuts again to 2 MiB/s and steps delay to 15s
        val afterSecondStall = pacer.onStallSignal()
        assertEquals(15_000L, afterSecondStall.currentInterPartDelayMs)
        assertEquals(2L * 1024L * 1024L, afterSecondStall.currentRateLimitBytesPerSec)
    }

    @Test
    fun tokenBucketThrottlesWhenRateLimitActive() {
        var nowNanos = 1_000_000_000L
        val sleeps = mutableListOf<Long>()
        val pacer = UploadPacer(
            minRateLimitBytesPerSec = 1_000_000L, // 1 MB/s
            nanoClock = { nowNanos },
            sleeper = { ms ->
                sleeps += ms
                nowNanos += ms * 1_000_000L
            },
        )
        // Drive rate down to 1 MB/s
        repeat(5) { pacer.onRateLimitSignal(418) }
        assertEquals(1_000_000L, pacer.currentRateLimitBytesPerSec())

        // Write 2 MB in 256 KB chunks -> should sleep roughly >= 1000ms after initial burst.
        repeat(8) { pacer.acquireRateTokens(256 * 1024) }
        assertTrue("Expected token bucket sleeps, got $sleeps", sleeps.sum() >= 1_000L)
    }

    @Test
    fun acquireRateTokensHandlesZeroNanoClockAndUsesCeilForSubMillisecondDeficit() {
        var nowNs = 0L // Legitimate 0L nanoTime value must NOT trigger repeated burst refills
        val sleeps = mutableListOf<Long>()
        val pacer = UploadPacer(
            minRateLimitBytesPerSec = 1_536L * 1024L,
            nanoClock = { nowNs },
            sleeper = { ms ->
                sleeps += ms
                nowNs += ms * 1_000_000L
            },
        )
        pacer.onPartSuccess(bytes = 4L * 1024L * 1024L, elapsedMs = 1_000L) // 4 MiB/s
        pacer.onRateLimitSignal(429) // halves to 2 MiB/s, burst cap = 512 KiB

        // Consume initial 512 KiB burst at nowNs = 0L, then request 256 KiB while still at nowNs = 0L:
        // must sleep (125ms), NOT refill burst again!
        pacer.acquireRateTokens(512 * 1024)
        assertEquals(emptyList<Long>(), sleeps)
        pacer.acquireRateTokens(256 * 1024)
        assertEquals("Expected single 125ms sleep at 2 MiB/s, not burst refill", listOf(125L), sleeps)

        // Sub-0.5ms deficit: at 2 MiB/s (2,097,152 B/s), 1000 bytes = 0.476ms -> ceil = 1ms (single sleep, no extra wake)
        sleeps.clear()
        pacer.acquireRateTokens(1000)
        assertEquals("Sub-0.5ms deficit should wake once with ceil(ms)", listOf(1L), sleeps)
    }

    @Test
    fun interruptibleSleepUsesMonotonicDeadlineAgainstSliceOvershoot() {
        var nowNs = 10_000_000_000L
        val requestedSlices = mutableListOf<Long>()
        // Simulate Android Doze timer slack where each 250ms sleep actually takes 350ms
        UploadPacer.interruptibleSleepInternal(
            durationMs = 1_000L,
            nanoClock = { nowNs },
            rawSleep = { sliceMs ->
                requestedSlices += sliceMs
                nowNs += (sliceMs + 100L) * 1_000_000L
            },
        )
        // Expected slices: 250 (elapsed 350), 250 (elapsed 700), 250 (elapsed 1050 >= 1000 -> done in 3 slices, not 4!)
        assertEquals(listOf(250L, 250L, 250L), requestedSlices)
    }

    @Test
    fun stallSignalResetsTransientCounterToAvoidDoublePenalty() {
        val pacer = UploadPacer(
            baseInterPartDelayMs = 0L,
            consecutiveTransientThreshold = 2,
            jitterUnitRandom = { 0.0 },
            sleeper = {},
        )
        pacer.onPartSuccess(bytes = 8L * 1024L * 1024L, elapsedMs = 1_000L) // 8 MiB/s
        val afterStall = pacer.onStallSignal()
        assertEquals(4L * 1024L * 1024L, afterStall.currentRateLimitBytesPerSec)
        assertEquals(5_000L, afterStall.currentInterPartDelayMs)
        assertEquals(0, afterStall.consecutiveTransientErrors)

        // A single subsequent transient metadata error must NOT trigger a second immediate halving.
        val afterSingleTransient = pacer.onTransientFailureSignal()
        assertEquals(4L * 1024L * 1024L, afterSingleTransient.currentRateLimitBytesPerSec)
        assertEquals(5_000L, afterSingleTransient.currentInterPartDelayMs)
        assertEquals(1, afterSingleTransient.consecutiveTransientErrors)
    }
}
