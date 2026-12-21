package com.xayah.core.network.io

import java.io.InterruptedIOException
import java.util.ArrayDeque
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledFuture
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

/**
 * 上传 writeTo 阶段触发低速停滞（tarpit / 假活）时由看门狗抛出的异常。
 * 继承自 [InterruptedIOException]，由重试策略按瞬态超时/停滞分类处理。
 */
class UploadStallException(
    message: String,
    cause: Throwable? = null,
) : InterruptedIOException(message) {
    init {
        if (cause != null) initCause(cause)
    }
}

/**
 * 仅作用于 `writeTo` 发送阶段的低速看门狗（O2）。
 *
 * 设计要点：
 * - 在 [CountingFileRequestBody.writeTo] 期间以滑动窗口（默认 90 秒）统计净增字节速率；
 * - 若连续超过窗口时长且均速低于门槛（默认 32 KiB/s，并自动低于当前主动限速的 1/4 避免误杀），
 *   主动调用 [onTrip]（通常取消 OkHttp Call）提前终止假活连接；
 * - `writeTo` 正常写完最后字节进入 `finally` 后立刻调用 [stop]，绝不干预服务端「收完再转存」的 `readTimeout` 等待阶段。
 */
class UploadStallWatchdog(
    val windowMs: Long = DEFAULT_WINDOW_MS,
    val checkIntervalMs: Long = DEFAULT_CHECK_INTERVAL_MS,
    val minBytesPerSec: Long = DEFAULT_MIN_BYTES_PER_SEC,
    private val activeRateLimitProvider: () -> Long = { 0L },
    private val clockMs: () -> Long = System::currentTimeMillis,
    private val onTrip: () -> Unit = {},
) {
    private data class Sample(val timeMs: Long, val bytes: Long)

    private val lock = Any()
    private val samples = ArrayDeque<Sample>()
    private val running = AtomicBoolean(false)
    private val tripped = AtomicBoolean(false)
    private val reasonRef = AtomicReference<String?>(null)
    @Volatile
    private var scheduledFuture: ScheduledFuture<*>? = null

    val isTripped: Boolean
        get() = tripped.get()

    val isRunning: Boolean
        get() = running.get()

    val tripReason: String?
        get() = reasonRef.get()

    /** 计算当前生效的低速阈值：若主动限速已启用，阈值不高于限速值的 1/4（最低 4 KiB/s），避免误杀。 */
    fun effectiveMinBytesPerSec(): Long {
        val activeLimit = activeRateLimitProvider()
        return if (activeLimit > 0L) {
            minOf(minBytesPerSec, (activeLimit / 4L).coerceAtLeast(ABSOLUTE_FLOOR_BYTES_PER_SEC))
        } else {
            minBytesPerSec
        }
    }

    /** 启动后台轮询（仅在 writeTo 开始时调用）。 */
    fun start(bytesWrittenProvider: () -> Long) {
        if (!running.compareAndSet(false, true)) return
        tripped.set(false)
        reasonRef.set(null)
        synchronized(lock) {
            samples.clear()
            samples.addLast(Sample(clockMs(), bytesWrittenProvider()))
        }
        val period = checkIntervalMs.coerceAtLeast(50L)
        scheduledFuture = SHARED_SCHEDULER.scheduleWithFixedDelay(
            {
                if (!running.get()) return@scheduleWithFixedDelay
                runCatching { evaluate(clockMs(), bytesWrittenProvider()) }
            },
            period,
            period,
            TimeUnit.MILLISECONDS,
        )
    }

    /**
     * 立即停止看门狗（必须在 writeTo 的 finally 中调用，确保不干扰 readTimeout 阶段）。
     */
    fun stop() {
        running.set(false)
        scheduledFuture?.cancel(false)
        scheduledFuture = null
    }

    /**
     * 推进一次滑动窗口采样与判定（纯逻辑，可直接用于确定性 JVM 单测）。
     * 返回 true 表示本次调用触发了停滞判定。
     */
    fun evaluate(nowMs: Long, currentBytes: Long): Boolean {
        if (tripped.get()) return false
        val threshold = effectiveMinBytesPerSec()
        val reason: String? = synchronized(lock) {
            if (samples.isEmpty()) {
                samples.addLast(Sample(nowMs, currentBytes))
                return@synchronized null
            }
            samples.addLast(Sample(nowMs, currentBytes))
            val cutoff = nowMs - windowMs
            // 保留距离窗口起点最近的一个锚点样本
            while (samples.size > 2) {
                val iter = samples.iterator()
                iter.next()
                val second = iter.next()
                if (second.timeMs <= cutoff) {
                    samples.removeFirst()
                } else {
                    break
                }
            }
            val anchor = samples.first
            val elapsedMs = nowMs - anchor.timeMs
            if (elapsedMs < windowMs) return@synchronized null
            val deltaBytes = (currentBytes - anchor.bytes).coerceAtLeast(0L)
            val avgBytesPerSec = (deltaBytes * 1000L) / elapsedMs.coerceAtLeast(1L)
            if (avgBytesPerSec < threshold) {
                "Upload stalled during writeTo: avg=${avgBytesPerSec}B/s < floor=${threshold}B/s " +
                    "(delta=${deltaBytes}B over ${elapsedMs / 1000L}s)"
            } else {
                null
            }
        }
        if (reason != null && tripped.compareAndSet(false, true)) {
            reasonRef.set(reason)
            stop()
            onTrip()
            return true
        }
        return false
    }

    companion object {
        const val DEFAULT_WINDOW_MS: Long = 90_000L
        const val DEFAULT_CHECK_INTERVAL_MS: Long = 5_000L
        const val DEFAULT_MIN_BYTES_PER_SEC: Long = 32L * 1024L // 32 KiB/s
        private const val ABSOLUTE_FLOOR_BYTES_PER_SEC: Long = 4L * 1024L

        private val SHARED_SCHEDULER = Executors.newSingleThreadScheduledExecutor { runnable ->
            Thread(runnable, "webdav-stall-watchdog").apply { isDaemon = true }
        }
    }
}
