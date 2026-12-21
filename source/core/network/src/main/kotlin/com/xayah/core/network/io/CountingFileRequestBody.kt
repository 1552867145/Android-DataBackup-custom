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
    private val onProgress: (written: Long, total: Long) -> Unit,
) : RequestBody() {
    private val writtenCounter = AtomicLong(0L)

    /** 本次 attempt 实际写入 sink 的字节数。 */
    val bytesWritten: Long
        get() = writtenCounter.get()

    override fun contentType(): MediaType? = contentType

    override fun contentLength(): Long = file.length()

    override fun isOneShot(): Boolean = true

    override fun writeTo(sink: BufferedSink) {
        val total = file.length()
        writtenCounter.set(0L)
        var written = 0L
        val buffer = ByteArray(256 * 1024)
        onWriteStart?.invoke()
        try {
            file.inputStream().use { input ->
                while (true) {
                    if (Thread.currentThread().isInterrupted || isCancelled()) {
                        throw InterruptedIOException("Upload cancelled while writing request body")
                    }
                    val n = input.read(buffer)
                    if (n < 0) break
                    if (n == 0) continue
                    rateLimiter?.invoke(n)
                    if (Thread.currentThread().isInterrupted || isCancelled()) {
                        throw InterruptedIOException("Upload cancelled while writing request body")
                    }
                    sink.write(buffer, 0, n)
                    written += n
                    writtenCounter.set(written)
                    onProgress(written, total)
                }
            }
        } finally {
            onWriteEnd?.invoke()
        }
    }
}
