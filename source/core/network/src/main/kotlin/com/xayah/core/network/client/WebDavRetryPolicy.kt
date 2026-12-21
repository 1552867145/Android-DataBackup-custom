package com.xayah.core.network.client

import com.xayah.core.util.UploadPacer
import com.xayah.libsardine.impl.SardineException
import okhttp3.Response
import java.io.EOFException
import java.io.IOException
import java.io.InterruptedIOException
import java.net.ConnectException
import java.net.NoRouteToHostException
import java.net.ProtocolException
import java.net.SocketException
import java.net.SocketTimeoutException
import java.net.UnknownHostException
import java.nio.channels.ClosedByInterruptException
import java.text.SimpleDateFormat
import java.util.Locale
import java.util.TimeZone
import java.util.concurrent.atomic.AtomicInteger
import javax.net.ssl.SSLException
import javax.net.ssl.SSLHandshakeException
import javax.net.ssl.SSLPeerUnverifiedException
import kotlin.coroutines.cancellation.CancellationException
import kotlin.math.roundToLong
import kotlin.random.Random

/**
 * 结构化 WebDAV HTTP 错误，携带状态码、解析后的 Retry-After 秒数与截断正文摘要，
 * 供 [WebDavRetryPolicy] 做精确退避分类与可观测日志输出。
 */
class WebDavHttpException(
    val operation: String,
    val path: String,
    val statusCode: Int,
    val statusMessage: String,
    val retryAfterSeconds: Long? = null,
    val bodySnippet: String? = null,
) : IOException(buildMessage(operation, path, statusCode, statusMessage, retryAfterSeconds, bodySnippet)) {
    companion object {
        private const val MAX_BODY_SNIPPET_BYTES = 256

        fun fromResponse(
            operation: String,
            path: String,
            response: Response,
            nowEpochMs: Long = System.currentTimeMillis(),
        ): WebDavHttpException {
            val retryAfter = parseRetryAfterSeconds(response.header("Retry-After"), nowEpochMs)
            val snippet = runCatching {
                val peek = response.peekBody(MAX_BODY_SNIPPET_BYTES.toLong())
                peek.string()
                    .replace(Regex("\\s+"), " ")
                    .trim()
                    .take(MAX_BODY_SNIPPET_BYTES)
                    .ifEmpty { null }
            }.getOrNull()
            return WebDavHttpException(
                operation = operation,
                path = path,
                statusCode = response.code,
                statusMessage = response.message,
                retryAfterSeconds = retryAfter,
                bodySnippet = snippet,
            )
        }

        fun parseRetryAfterSeconds(
            headerValue: String?,
            nowEpochMs: Long = System.currentTimeMillis(),
        ): Long? {
            val trimmed = headerValue?.trim()?.ifEmpty { null } ?: return null
            trimmed.toLongOrNull()?.let { seconds ->
                return seconds.coerceAtLeast(0L)
            }
            val formats = arrayOf(
                "EEE, dd MMM yyyy HH:mm:ss zzz",
                "EEEE, dd-MMM-yy HH:mm:ss zzz",
                "EEE MMM d HH:mm:ss yyyy",
            )
            for (pattern in formats) {
                val parsed = runCatching {
                    SimpleDateFormat(pattern, Locale.US).apply {
                        timeZone = TimeZone.getTimeZone("GMT")
                        isLenient = false
                    }.parse(trimmed)
                }.getOrNull()
                if (parsed != null) {
                    val deltaMs = parsed.time - nowEpochMs
                    return if (deltaMs <= 0L) 0L else (deltaMs + 999L) / 1000L
                }
            }
            return null
        }

        private fun buildMessage(
            operation: String,
            path: String,
            statusCode: Int,
            statusMessage: String,
            retryAfterSeconds: Long?,
            bodySnippet: String?,
        ): String = buildString {
            append("WebDAV ").append(operation).append(" failed for ").append(path)
            append(": HTTP ").append(statusCode)
            if (statusMessage.isNotBlank()) append(' ').append(statusMessage)
            if (retryAfterSeconds != null) append(" (Retry-After=").append(retryAfterSeconds).append("s)")
            if (!bodySnippet.isNullOrBlank()) append(" body=\"").append(bodySnippet).append('"')
        }
    }
}

/**
 * 读写超时解耦与动态 callTimeout 计算（O1）。
 *
 * - writeTimeout 收紧至 120s（单次 256 KB 写阻塞上限，不再把死连接拖到 600s）；
 * - readTimeout 按文件大小在 [180s, 600s] 内动态缩放，兼容「先收完再转存」的网关后端；
 * - callTimeout 按最低 512 KiB/s 均速 + readTimeout 保底 300s，避免低速 tarpit 无限挂起；
 * - 元数据客户端独立设 90s callTimeout（流式大文件下载不设 90s callTimeout）。
 */
object WebDavUploadTimeouts {
    const val METADATA_CONNECT_TIMEOUT_SEC: Long = 15L
    const val METADATA_READ_TIMEOUT_SEC: Long = 60L
    const val METADATA_WRITE_TIMEOUT_SEC: Long = 60L
    const val METADATA_CALL_TIMEOUT_SEC: Long = 90L
    const val METADATA_POOL_KEEP_ALIVE_SEC: Long = 60L

    const val UPLOAD_CONNECT_TIMEOUT_SEC: Long = 15L
    const val UPLOAD_WRITE_TIMEOUT_SEC: Long = 120L
    const val UPLOAD_MIN_READ_TIMEOUT_SEC: Long = 180L
    const val UPLOAD_MAX_READ_TIMEOUT_SEC: Long = 600L
    const val UPLOAD_MIN_CALL_TIMEOUT_SEC: Long = 300L
    const val UPLOAD_POOL_KEEP_ALIVE_SEC: Long = 45L

    private const val READ_SCALE_BYTES_PER_SEC: Long = 2L * 1024L * 1024L // 2 MiB/s
    private const val READ_BASE_OVERHEAD_SEC: Long = 120L
    private const val CALL_FLOOR_BYTES_PER_SEC: Long = 512L * 1024L // 512 KiB/s

    data class Spec(
        val connectTimeoutSec: Long,
        val writeTimeoutSec: Long,
        val readTimeoutSec: Long,
        val callTimeoutSec: Long,
    )

    fun forFileSize(fileSizeBytes: Long): Spec {
        val safeBytes = fileSizeBytes.coerceAtLeast(0L)
        val readSec = (safeBytes / READ_SCALE_BYTES_PER_SEC + READ_BASE_OVERHEAD_SEC)
            .coerceIn(UPLOAD_MIN_READ_TIMEOUT_SEC, UPLOAD_MAX_READ_TIMEOUT_SEC)
        val callSec = maxOf(UPLOAD_MIN_CALL_TIMEOUT_SEC, safeBytes / CALL_FLOOR_BYTES_PER_SEC + readSec)
        return Spec(
            connectTimeoutSec = UPLOAD_CONNECT_TIMEOUT_SEC,
            writeTimeoutSec = UPLOAD_WRITE_TIMEOUT_SEC,
            readTimeoutSec = readSec,
            callTimeoutSec = callSec,
        )
    }
}

/**
 * 后端无关的 WebDAV 统一错误分类与退避重试策略（B1）。
 *
 * - 限流/WAF 类（418 / 429 / 503）：长指数退避（30s → 60s → 120s → 240s → 300s，含 ±20% jitter 并遵守 Retry-After）。
 * - 服务端/传输瞬时故障（408 / 500 / 502 / 504 / 520..524 及 socket/timeout/EOF）：中指数退避（5s → 15s → 45s → 90s）；
 *   连续触发达到阈值（默认 2 次）自动升级至长退避档，覆盖代理吞掉 418 转成 500/断连的场景。
 * - 不可重试客户端/协议错误（400 / 401 / 403 / 404 / 405 / 409 / 412 / 413 / 415 / 422 / 501 / 507、TLS 证书握手失败、线程中断等）：零重试。
 */
class WebDavRetryPolicy(
    val rateLimitDelaysMs: LongArray = DEFAULT_RATE_LIMIT_DELAYS_MS,
    val transientDelaysMs: LongArray = DEFAULT_TRANSIENT_DELAYS_MS,
    val consecutiveEscalationThreshold: Int = DEFAULT_CONSECUTIVE_ESCALATION_THRESHOLD,
    val maxRetryAfterMs: Long = DEFAULT_MAX_RETRY_AFTER_MS,
    val jitterRatio: Double = DEFAULT_JITTER_RATIO,
    private val jitterUnitRandom: () -> Double = { Random.nextDouble(-1.0, 1.0) },
    private val sleeper: (Long) -> Unit = UploadPacer::interruptibleSleep,
) {
    enum class RetryCategory {
        RATE_LIMITED,
        TRANSIENT_SERVER_OR_IO,
        NON_RETRYABLE,
    }

    data class Decision(
        val category: RetryCategory,
        val shouldRetry: Boolean,
        val delayMs: Long,
        val escalated: Boolean,
        val statusCode: Int?,
        val maxRetries: Int,
    )

    private val consecutiveTransientFailures = AtomicInteger(0)

    fun consecutiveTransientCount(): Int = consecutiveTransientFailures.get()

    fun recordSuccess() {
        consecutiveTransientFailures.set(0)
    }

    fun classifyStatusCode(code: Int): RetryCategory = when (code) {
        418, 429, 503 -> RetryCategory.RATE_LIMITED
        408, 500, 502, 504, 520, 521, 522, 523, 524 -> RetryCategory.TRANSIENT_SERVER_OR_IO
        else -> RetryCategory.NON_RETRYABLE
    }

    fun classify(error: Throwable): RetryCategory {
        if (error is CancellationException || error is InterruptedException || error is ClosedByInterruptException) {
            return RetryCategory.NON_RETRYABLE
        }
        if (Thread.currentThread().isInterrupted) {
            return RetryCategory.NON_RETRYABLE
        }
        // Inspect exception and cause chain for structured HTTP / non-retryable TLS / transient IO.
        val chain = generateSequence(error) { it.cause }.take(8).toList()
        if (chain.any {
                it is CancellationException ||
                    it is InterruptedException ||
                    it is ClosedByInterruptException ||
                    it is WebDavCircuitOpenException ||
                    it is SSLHandshakeException ||
                    it is SSLPeerUnverifiedException ||
                    it is SecurityException ||
                    it is IllegalArgumentException ||
                    it is IllegalStateException
            }
        ) {
            return RetryCategory.NON_RETRYABLE
        }
        chain.filterIsInstance<WebDavHttpException>().firstOrNull()?.let { http ->
            return classifyStatusCode(http.statusCode)
        }
        chain.filterIsInstance<SardineException>().firstOrNull()?.let { sardine ->
            return classifyStatusCode(sardine.statusCode)
        }
        if (chain.any { isTransientNetworkException(it) }) {
            return RetryCategory.TRANSIENT_SERVER_OR_IO
        }
        return RetryCategory.NON_RETRYABLE
    }

    /**
     * 针对第 [attempt] 次失败（0-based：0 表示首次请求失败）计算重试决策与退避时长。
     */
    fun evaluateRetry(error: Throwable, attempt: Int): Decision {
        val httpError = generateSequence(error) { it.cause }.filterIsInstance<WebDavHttpException>().firstOrNull()
        val sardineError = generateSequence(error) { it.cause }.filterIsInstance<SardineException>().firstOrNull()
        val statusCode = httpError?.statusCode ?: sardineError?.statusCode
        val category = classify(error)

        return when (category) {
            RetryCategory.NON_RETRYABLE -> Decision(
                category = category,
                shouldRetry = false,
                delayMs = 0L,
                escalated = false,
                statusCode = statusCode,
                maxRetries = 0,
            )

            RetryCategory.RATE_LIMITED -> {
                consecutiveTransientFailures.set(0)
                val maxRetries = rateLimitDelaysMs.size
                if (attempt >= maxRetries) {
                    Decision(category, shouldRetry = false, delayMs = 0L, escalated = false, statusCode = statusCode, maxRetries = maxRetries)
                } else {
                    val baseDelay = applyJitter(rateLimitDelaysMs[attempt])
                    val retryAfterMs = httpError?.retryAfterSeconds
                        ?.takeIf { it > 0L }
                        ?.let { (it * 1000L).coerceAtMost(maxRetryAfterMs) }
                    val finalDelay = if (retryAfterMs != null) maxOf(baseDelay, retryAfterMs) else baseDelay
                    Decision(category, shouldRetry = true, delayMs = finalDelay, escalated = false, statusCode = statusCode, maxRetries = maxRetries)
                }
            }

            RetryCategory.TRANSIENT_SERVER_OR_IO -> {
                val consecutive = consecutiveTransientFailures.incrementAndGet()
                val escalated = consecutive >= consecutiveEscalationThreshold
                val schedule = if (escalated) rateLimitDelaysMs else transientDelaysMs
                val maxRetries = schedule.size
                if (attempt >= maxRetries) {
                    Decision(category, shouldRetry = false, delayMs = 0L, escalated = escalated, statusCode = statusCode, maxRetries = maxRetries)
                } else {
                    val finalDelay = applyJitter(schedule[attempt])
                    Decision(category, shouldRetry = true, delayMs = finalDelay, escalated = escalated, statusCode = statusCode, maxRetries = maxRetries)
                }
            }
        }
    }

    fun sleep(delayMs: Long) {
        if (delayMs > 0L) sleeper(delayMs)
    }

    private fun applyJitter(delayMs: Long): Long {
        if (jitterRatio <= 0.0 || delayMs <= 0L) return delayMs
        val factor = 1.0 + (jitterUnitRandom().coerceIn(-1.0, 1.0) * jitterRatio)
        return (delayMs * factor).roundToLong().coerceAtLeast(0L)
    }

    private fun isTransientNetworkException(t: Throwable): Boolean {
        if (t is SocketException ||
            t is SocketTimeoutException ||
            t is EOFException ||
            t is ConnectException ||
            t is UnknownHostException ||
            t is NoRouteToHostException ||
            t is ProtocolException ||
            t is SSLException
        ) {
            return true
        }
        if (t is InterruptedIOException) {
            // Okio timeouts throw InterruptedIOException("timeout"); thread interruption is already filtered above.
            return !Thread.currentThread().isInterrupted
        }
        if (t is IOException) {
            val className = t.javaClass.name
            if (className.endsWith("StreamResetException") || className.endsWith("ConnectionShutdownException")) {
                return true
            }
            val msg = t.message?.lowercase().orEmpty()
            if ("unexpected end of stream" in msg ||
                "connection reset" in msg ||
                "broken pipe" in msg ||
                "connection timed out" in msg ||
                "software caused connection abort" in msg ||
                "stream was reset" in msg
            ) {
                return true
            }
        }
        return false
    }

    companion object {
        val DEFAULT_RATE_LIMIT_DELAYS_MS: LongArray = longArrayOf(30_000L, 60_000L, 120_000L, 240_000L, 300_000L)
        val DEFAULT_TRANSIENT_DELAYS_MS: LongArray = longArrayOf(5_000L, 15_000L, 45_000L, 90_000L)
        const val DEFAULT_CONSECUTIVE_ESCALATION_THRESHOLD: Int = 2
        const val DEFAULT_MAX_RETRY_AFTER_MS: Long = 600_000L
        const val DEFAULT_JITTER_RATIO: Double = 0.2
        const val LONG_BACKOFF_EVICT_POOL_THRESHOLD_MS: Long = 15_000L
    }
}
