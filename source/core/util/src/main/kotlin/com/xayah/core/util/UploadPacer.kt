package com.xayah.core.util

import java.io.InterruptedIOException
import kotlin.math.ceil
import kotlin.math.roundToLong
import kotlin.random.Random

/**
 * 后端无关的自适应卷间间隔与流式速率控制（AIMD：T3 + 可配基础间隔 T1）。
 *
 * 设计要点：
 * - 无故障且未配置基础间隔时零额外等待、零限速损耗（本地 NAS/dufs 满速运行）。
 * - 一旦收到限流（418/429/503）或连续服务端/传输故障信号，自动拉大卷间间隔并减半发送速率。
 * - 连续成功若干分卷（默认 5 卷）后缓步恢复间隔与速率，直至回到基础间隔/无限制。
 * - 所有等待与时钟均可注入，便于 JVM 确定性单测，且严格响应线程中断。
 */
class UploadPacer(
    baseInterPartDelayMs: Long = 0L,
    private val minRateLimitBytesPerSec: Long = DEFAULT_MIN_RATE_LIMIT_BYTES_PER_SEC,
    private val maxInterPartDelayMs: Long = DEFAULT_MAX_INTER_PART_DELAY_MS,
    private val recoverySuccessThreshold: Int = DEFAULT_RECOVERY_SUCCESS_THRESHOLD,
    private val consecutiveTransientThreshold: Int = DEFAULT_CONSECUTIVE_TRANSIENT_THRESHOLD,
    private val jitterRatio: Double = DEFAULT_JITTER_RATIO,
    private val nanoClock: () -> Long = System::nanoTime,
    private val jitterUnitRandom: () -> Double = { Random.nextDouble(-1.0, 1.0) },
    private val sleeper: (Long) -> Unit = ::interruptibleSleep,
) {
    data class Snapshot(
        val baseInterPartDelayMs: Long,
        val currentInterPartDelayMs: Long,
        val currentRateLimitBytesPerSec: Long,
        val lastObservedBytesPerSec: Long,
        val consecutiveSuccesses: Int,
        val consecutiveTransientErrors: Int,
    )

    private val lock = Any()
    private var baseDelayMs: Long = baseInterPartDelayMs.coerceIn(0L, maxInterPartDelayMs)
    private var currentDelayMs: Long = baseDelayMs
    private var currentRateBytesPerSec: Long = 0L // 0 = unlimited
    private var observedBytesPerSec: Long = 0L
    private var consecutiveSuccesses: Int = 0
    private var consecutiveTransientErrors: Int = 0

    // Token bucket state (guarded by tokenLock to avoid blocking state updates)
    private val tokenLock = Any()
    private var tokenBucketBytes: Double = 0.0
    private var lastTokenRefillNanos: Long = 0L
    private var tokenBucketInitialized: Boolean = false

    fun snapshot(): Snapshot = synchronized(lock) {
        Snapshot(
            baseInterPartDelayMs = baseDelayMs,
            currentInterPartDelayMs = currentDelayMs,
            currentRateLimitBytesPerSec = currentRateBytesPerSec,
            lastObservedBytesPerSec = observedBytesPerSec,
            consecutiveSuccesses = consecutiveSuccesses,
            consecutiveTransientErrors = consecutiveTransientErrors,
        )
    }

    /** 更新基础卷间间隔（T1 配置变更时调用）；不低于当前 AIMD 已退让值。 */
    fun setBaseInterPartDelayMs(delayMs: Long) = synchronized(lock) {
        baseDelayMs = delayMs.coerceIn(0L, maxInterPartDelayMs)
        if (currentDelayMs < baseDelayMs) {
            currentDelayMs = baseDelayMs
        }
    }

    /** 显式限流/WAF 信号（418 / 429 / 503）：乘性降速 + 拉大卷间间隔。 */
    fun onRateLimitSignal(statusCode: Int = 429): Snapshot = synchronized(lock) {
        consecutiveSuccesses = 0
        consecutiveTransientErrors = 0
        currentDelayMs = nextRateLimitDelay(currentDelayMs)
        val referenceRate = when {
            currentRateBytesPerSec > 0L -> currentRateBytesPerSec
            observedBytesPerSec > 0L -> observedBytesPerSec
            else -> DEFAULT_FALLBACK_REFERENCE_BYTES_PER_SEC
        }
        currentRateBytesPerSec = (referenceRate / 2L).coerceAtLeast(minRateLimitBytesPerSec)
        resetTokenBucketLocked()
        snapshot()
    }

    /** 写入期停滞/长超时强信号：首次即刻减半速率并拉大卷间间隔，避免下一次重试继续满速撞墙。 */
    fun onStallSignal(): Snapshot = synchronized(lock) {
        consecutiveSuccesses = 0
        consecutiveTransientErrors = 0
        currentDelayMs = nextTransientDelay(currentDelayMs)
        val referenceRate = when {
            currentRateBytesPerSec > 0L -> currentRateBytesPerSec
            observedBytesPerSec > 0L -> observedBytesPerSec
            else -> DEFAULT_FALLBACK_REFERENCE_BYTES_PER_SEC
        }
        currentRateBytesPerSec = (referenceRate / 2L).coerceAtLeast(minRateLimitBytesPerSec)
        resetTokenBucketLocked()
        snapshot()
    }

    /** 服务端 5xx / 写超时 / 断连弱信号：连续达到阈值时视同隐性限流并降速。 */
    fun onTransientFailureSignal(): Snapshot = synchronized(lock) {
        consecutiveSuccesses = 0
        consecutiveTransientErrors++
        if (consecutiveTransientErrors >= consecutiveTransientThreshold) {
            currentDelayMs = nextTransientDelay(currentDelayMs)
            val referenceRate = when {
                currentRateBytesPerSec > 0L -> currentRateBytesPerSec
                observedBytesPerSec > 0L -> observedBytesPerSec
                else -> DEFAULT_FALLBACK_REFERENCE_BYTES_PER_SEC
            }
            currentRateBytesPerSec = (referenceRate / 2L).coerceAtLeast(minRateLimitBytesPerSec)
            resetTokenBucketLocked()
        }
        snapshot()
    }

    /** 记录分卷上传成功；大卷更新实测吞吐，连续成功达到 K 卷后缓步加性恢复。 */
    fun onPartSuccess(bytes: Long, elapsedMs: Long): Snapshot = synchronized(lock) {
        consecutiveTransientErrors = 0
        if (bytes >= MIN_SAMPLE_BYTES && elapsedMs >= MIN_SAMPLE_ELAPSED_MS) {
            val sampleRate = (bytes * 1000L) / elapsedMs
            observedBytesPerSec = if (observedBytesPerSec <= 0L) {
                sampleRate
            } else {
                // EMA smoothing (70% history, 30% latest)
                ((observedBytesPerSec * 7L) + (sampleRate * 3L)) / 10L
            }
        }
        consecutiveSuccesses++
        if (consecutiveSuccesses >= recoverySuccessThreshold) {
            consecutiveSuccesses = 0
            if (currentDelayMs > baseDelayMs) {
                val reduced = (currentDelayMs * 3L) / 4L
                currentDelayMs = if (reduced - baseDelayMs < 1_000L) baseDelayMs else reduced.coerceAtLeast(baseDelayMs)
            }
            if (currentRateBytesPerSec > 0L) {
                val increased = ((currentRateBytesPerSec * 6L) / 5L).coerceAtLeast(currentRateBytesPerSec + 256L * 1024L)
                val clearThreshold = if (observedBytesPerSec > 0L) {
                    maxOf((observedBytesPerSec * 5L) / 4L, UNLIMITED_RECOVERY_CEILING_BYTES_PER_SEC)
                } else {
                    UNLIMITED_RECOVERY_CEILING_BYTES_PER_SEC
                }
                currentRateBytesPerSec = if (increased >= clearThreshold) 0L else increased
                resetTokenBucketLocked()
            }
        }
        snapshot()
    }

    /** 在非首卷上传前执行卷间停顿（含 ±jitter 抖动）。返回实际等待毫秒数。 */
    fun paceBeforeNextPart(partIndex: Int, onWait: (Long) -> Unit = {}): Long {
        if (partIndex <= 0) return 0L
        val targetDelay = synchronized(lock) { currentDelayMs }
        if (targetDelay <= 0L) return 0L
        val waitMs = applyJitter(targetDelay)
        if (waitMs <= 0L) return 0L
        onWait(waitMs)
        sleeper(waitMs)
        return waitMs
    }

    /**
     * 令牌桶流式限速：无限速（0）时立即返回零开销；
     * 处于降速态时按当前 [currentRateLimitBytesPerSec] 平滑放行。
     */
    fun acquireRateTokens(bytes: Int) {
        if (bytes <= 0) return
        while (true) {
            if (Thread.currentThread().isInterrupted) {
                throw InterruptedIOException("Upload pacing interrupted")
            }
            val rate = synchronized(lock) { currentRateBytesPerSec }
            if (rate <= 0L) return
            val waitMs: Long = synchronized(tokenLock) {
                val now = nanoClock()
                if (!tokenBucketInitialized) {
                    tokenBucketInitialized = true
                    lastTokenRefillNanos = now
                    // Allow a small burst (up to 1 second of rate or 512 KiB) so initial chunk writes smoothly.
                    tokenBucketBytes = minOf(rate.toDouble(), MAX_BURST_BYTES.toDouble())
                } else {
                    val elapsedNanos = (now - lastTokenRefillNanos).coerceAtLeast(0L)
                    lastTokenRefillNanos = now
                    val added = (elapsedNanos.toDouble() / 1_000_000_000.0) * rate.toDouble()
                    val burstCap = maxOf(bytes.toDouble(), minOf(rate.toDouble(), MAX_BURST_BYTES.toDouble()))
                    tokenBucketBytes = (tokenBucketBytes + added).coerceAtMost(burstCap)
                }
                if (tokenBucketBytes >= bytes.toDouble()) {
                    tokenBucketBytes -= bytes.toDouble()
                    0L
                } else {
                    val deficit = bytes.toDouble() - tokenBucketBytes
                    ceil((deficit / rate.toDouble()) * 1000.0).toLong().coerceAtLeast(1L)
                }
            }
            if (waitMs <= 0L) return
            sleeper(waitMs)
        }
    }

    /** 当前有效速率限制（字节/秒，0 表示不限速）。 */
    fun currentRateLimitBytesPerSec(): Long = synchronized(lock) { currentRateBytesPerSec }

    private fun nextRateLimitDelay(current: Long): Long = when {
        current < 10_000L -> 10_000L
        current < 30_000L -> 30_000L
        else -> maxInterPartDelayMs
    }.coerceIn(baseDelayMs, maxInterPartDelayMs)

    private fun nextTransientDelay(current: Long): Long = when {
        current < 5_000L -> 5_000L
        current < 15_000L -> 15_000L
        current < 30_000L -> 30_000L
        else -> maxInterPartDelayMs
    }.coerceIn(baseDelayMs, maxInterPartDelayMs)

    private fun applyJitter(delayMs: Long): Long {
        if (jitterRatio <= 0.0 || delayMs <= 0L) return delayMs
        val factor = 1.0 + (jitterUnitRandom().coerceIn(-1.0, 1.0) * jitterRatio)
        return (delayMs * factor).roundToLong().coerceAtLeast(0L)
    }

    private fun resetTokenBucketLocked() {
        synchronized(tokenLock) {
            tokenBucketInitialized = false
            lastTokenRefillNanos = 0L
            tokenBucketBytes = 0.0
        }
    }

    companion object {
        const val DEFAULT_MIN_RATE_LIMIT_BYTES_PER_SEC: Long = 1_536L * 1024L // 1.5 MiB/s
        const val DEFAULT_MAX_INTER_PART_DELAY_MS: Long = 60_000L
        const val DEFAULT_RECOVERY_SUCCESS_THRESHOLD: Int = 5
        const val DEFAULT_CONSECUTIVE_TRANSIENT_THRESHOLD: Int = 2
        const val DEFAULT_JITTER_RATIO: Double = 0.2
        private const val DEFAULT_FALLBACK_REFERENCE_BYTES_PER_SEC: Long = 8L * 1024L * 1024L // 8 MiB/s
        private const val UNLIMITED_RECOVERY_CEILING_BYTES_PER_SEC: Long = 16L * 1024L * 1024L // 16 MiB/s
        private const val MIN_SAMPLE_BYTES: Long = 1L * 1024L * 1024L // 1 MiB
        private const val MIN_SAMPLE_ELAPSED_MS: Long = 200L
        private const val MAX_BURST_BYTES: Long = 512L * 1024L
        private const val SLEEP_SLICE_MS: Long = 250L

        fun interruptibleSleep(durationMs: Long) {
            interruptibleSleepInternal(durationMs, System::nanoTime, Thread::sleep)
        }

        internal fun interruptibleSleepInternal(
            durationMs: Long,
            nanoClock: () -> Long,
            rawSleep: (Long) -> Unit,
        ) {
            if (durationMs <= 0L) return
            val durationNs = if (durationMs > Long.MAX_VALUE / 1_000_000L) {
                Long.MAX_VALUE
            } else {
                durationMs * 1_000_000L
            }
            val startNs = nanoClock()
            while (true) {
                if (Thread.currentThread().isInterrupted) {
                    throw InterruptedIOException("Sleep interrupted")
                }
                val elapsedNs = (nanoClock() - startNs).coerceAtLeast(0L)
                val remainingNs = durationNs - elapsedNs
                if (remainingNs <= 0L) return
                val remainingMs = ((remainingNs + 999_999L) / 1_000_000L).coerceAtLeast(1L)
                val slice = minOf(remainingMs, SLEEP_SLICE_MS)
                try {
                    rawSleep(slice)
                } catch (e: InterruptedException) {
                    Thread.currentThread().interrupt()
                    throw InterruptedIOException("Sleep interrupted").apply { initCause(e) }
                }
            }
        }
    }
}
