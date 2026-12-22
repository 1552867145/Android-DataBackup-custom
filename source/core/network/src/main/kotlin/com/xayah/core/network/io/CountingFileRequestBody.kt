package com.xayah.core.network.io

import okhttp3.MediaType
import okhttp3.RequestBody
import okio.BufferedSink
import java.io.File
import java.io.InterruptedIOException
import java.util.concurrent.atomic.AtomicLong

/**
 * 带上传进度的单次发送 RequestBody：边读文件边写 sink，每写一块回调一次进度。
 *
 * - [isOneShot] 恒为 true：禁止 OkHttp RetryAndFollowUpInterceptor 在零延迟、零远端探测下静默重传请求体；
 *   重试由上层 [com.xayah.core.network.client.WebDavRetryPolicy] 统一控制。
 * - 记录实际已写入字节数 [bytesWritten]，供 P2 在连接中断后核对是否已发完完整文件。
 * - 支持可选令牌桶限速 [rateLimiter]（T3 自适应降速）与传输生命周期钩子（Phase B O2 低速看门狗）。
 */
class CountingFileRequestBody(
    private val file: File,
    private val contentType: MediaType?,
    private val rateLimiter: ((Int) -> Unit)? = null,
    private val isCancelled: () -> Boolean = { false },
    private val onWriteStart: (() -> Unit)? = null,
    private val onWriteEnd: (() -> Unit)? = null,
    private val clockNs: () -> Long = System::nanoTime,
    private val onProgress: (written: Long, total: Long) -> Unit,
) : RequestBody() {
    private val writtenCounter = AtomicLong(0L)
    private val writeStartNsCounter = AtomicLong(UNSET_NS)
    private val lastProgressNsCounter = AtomicLong(UNSET_NS)
    private val writeEndNsCounter = AtomicLong(UNSET_NS)
    private val readNsCounter = AtomicLong(0L)
    private val throttleNsCounter = AtomicLong(0L)
    private val socketWriteNsCounter = AtomicLong(0L)
    @Volatile
    private var writeCompleted: Boolean = false
    @Volatile
    private var currentStage: String = STAGE_IDLE

    /** 本次 attempt 实际写入 sink 的字节数。 */
    val bytesWritten: Long
        get() = writtenCounter.get()

    /** 本次 attempt 是否完整写完所有字节并成功完成尾部 [BufferedSink.flush]。 */
    val isWriteCompleted: Boolean
        get() = writeCompleted

    /** 当前（或失败停滞时所处的）写体阶段：idle/read/throttle/sinkWrite/flush/done。 */
    val activeStage: String
        get() = currentStage

    /** 累计本地文件读取耗时（毫秒）。 */
    val readMs: Long
        get() = readNsCounter.get().coerceAtLeast(0L) / 1_000_000L

    /** 累计令牌桶限速等待耗时（毫秒）。 */
    val throttleMs: Long
        get() = throttleNsCounter.get().coerceAtLeast(0L) / 1_000_000L

    /** 累计写入底层 sink 与尾部 flush 耗时（毫秒）。 */
    val socketWriteMs: Long
        get() = socketWriteNsCounter.get().coerceAtLeast(0L) / 1_000_000L

    /** 从 writeTo 开始到最近一次成功推进字节数的有效写入耗时（毫秒）。 */
    val writeActiveMs: Long
        get() {
            val start = writeStartNsCounter.get()
            val last = lastProgressNsCounter.get()
            if (start == UNSET_NS || last == UNSET_NS) return 0L
            return ((last - start).coerceAtLeast(0L)) / 1_000_000L
        }

    /** writeTo 整体耗时（毫秒）；未结束时返回从开始到当前的耗时。 */
    val writeTotalMs: Long
        get() {
            val start = writeStartNsCounter.get()
            if (start == UNSET_NS) return 0L
            val end = writeEndNsCounter.get().takeIf { it != UNSET_NS } ?: clockNs()
            return ((end - start).coerceAtLeast(0L)) / 1_000_000L
        }

    /** 距最近一次成功推进字节（或 writeTo 开始）已经停滞的耗时（毫秒）；若 writeTo 已退出则截至退出时刻。 */
    fun stalledForMs(nowNs: Long? = null): Long {
        val start = writeStartNsCounter.get()
        if (start == UNSET_NS) return 0L
        val ref = lastProgressNsCounter.get().takeIf { it != UNSET_NS } ?: start
        val end = nowNs ?: writeEndNsCounter.get().takeIf { it != UNSET_NS } ?: clockNs()
        return ((end - ref).coerceAtLeast(0L)) / 1_000_000L
    }

    override fun contentType(): MediaType? = contentType

    override fun contentLength(): Long = file.length()

    override fun isOneShot(): Boolean = true

    override fun writeTo(sink: BufferedSink) {
        val total = file.length()
        writtenCounter.set(0L)
        writeCompleted = false
        currentStage = STAGE_READ
        readNsCounter.set(0L)
        throttleNsCounter.set(0L)
        socketWriteNsCounter.set(0L)
        writeStartNsCounter.set(clockNs())
        lastProgressNsCounter.set(UNSET_NS)
        writeEndNsCounter.set(UNSET_NS)
        var written = 0L
        val buffer = ByteArray(256 * 1024)
        onWriteStart?.invoke()
        try {
            file.inputStream().use { input ->
                while (true) {
                    if (Thread.currentThread().isInterrupted || isCancelled()) {
                        throw InterruptedIOException("Upload cancelled while writing request body")
                    }
                    currentStage = STAGE_READ
                    val readStart = clockNs()
                    val n = try {
                        input.read(buffer)
                    } finally {
                        readNsCounter.addAndGet((clockNs() - readStart).coerceAtLeast(0L))
                    }
                    if (n < 0) break
                    if (n == 0) continue
                    val limiter = rateLimiter
                    if (limiter != null) {
                        currentStage = STAGE_THROTTLE
                        val throttleStart = clockNs()
                        try {
                            limiter.invoke(n)
                        } finally {
                            throttleNsCounter.addAndGet((clockNs() - throttleStart).coerceAtLeast(0L))
                        }
                    }
                    if (Thread.currentThread().isInterrupted || isCancelled()) {
                        throw InterruptedIOException("Upload cancelled while writing request body")
                    }
                    currentStage = STAGE_SINK_WRITE
                    val writeStart = clockNs()
                    try {
                        sink.write(buffer, 0, n)
                    } finally {
                        socketWriteNsCounter.addAndGet((clockNs() - writeStart).coerceAtLeast(0L))
                    }
                    val afterWrite = clockNs()
                    written += n
                    writtenCounter.set(written)
                    lastProgressNsCounter.set(afterWrite)
                    onProgress(written, total)
                }
            }
            // 将 Okio RealBufferedSink 尾部残留缓冲（最多 8191B）在看门狗仍活跃时刷出到底层 socket
            currentStage = STAGE_FLUSH
            val flushStart = clockNs()
            try {
                sink.flush()
            } finally {
                socketWriteNsCounter.addAndGet((clockNs() - flushStart).coerceAtLeast(0L))
            }
            currentStage = STAGE_DONE
            writeCompleted = true
        } finally {
            writeEndNsCounter.set(clockNs())
            onWriteEnd?.invoke()
        }
    }

    companion object {
        private const val UNSET_NS: Long = Long.MIN_VALUE
        const val STAGE_IDLE: String = "idle"
        const val STAGE_READ: String = "read"
        const val STAGE_THROTTLE: String = "throttle"
        const val STAGE_SINK_WRITE: String = "sinkWrite"
        const val STAGE_FLUSH: String = "flush"
        const val STAGE_DONE: String = "done"
    }
}
