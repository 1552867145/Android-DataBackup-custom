package com.xayah.core.service.packages.backup

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableJob
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.coroutines.CoroutineContext

/**
 * 长耗时备份/续传期间的静默守护租约续期心跳。
 *
 * Root 端 [com.xayah.core.util.PackageBackupQuiescence.DEFAULT_LEASE_TTL_MS] 默认 30 分钟，
 * 大体积应用（如 50+ GiB）打包或跨次续传上传常超过 30 分钟。在活跃备份协程内以短于 TTL 的周期
 * 定期调用 [renew] 续租，既防止合法长耗时任务在提交前因租约过期抛出 `Backup guard was lost`，
 * 又保留进程崩溃（IBinder DeathRecipient）与协程取消后的即时释放安全边界。
 */
internal object QuiescenceLeaseHeartbeat {
    const val DEFAULT_INTERVAL_MS: Long = 10L * 60L * 1000L // 10 min (< 30 min TTL)
    const val DEFAULT_ERROR_RETRY_DELAY_MS: Long = 30L * 1000L // 30s retry on transient IPC error
    const val DEFAULT_MAX_CONSECUTIVE_ERRORS: Int = 10
    const val DEFAULT_STOP_TIMEOUT_MS: Long = 5L * 1000L

    class Handle internal constructor(
        private val supervisor: CompletableJob,
        private val job: Job,
        private val stopTimeoutMs: Long = DEFAULT_STOP_TIMEOUT_MS,
    ) {
        val isActive: Boolean
            get() = job.isActive

        suspend fun stop() {
            try {
                job.cancel()
                withTimeoutOrNull(stopTimeoutMs) {
                    job.join()
                }
            } finally {
                supervisor.cancel()
            }
        }
    }

    fun start(
        parentContext: CoroutineContext,
        intervalMs: Long = DEFAULT_INTERVAL_MS,
        errorRetryDelayMs: Long = DEFAULT_ERROR_RETRY_DELAY_MS,
        maxConsecutiveErrors: Int = DEFAULT_MAX_CONSECUTIVE_ERRORS,
        stopTimeoutMs: Long = DEFAULT_STOP_TIMEOUT_MS,
        dispatcher: CoroutineContext = Dispatchers.IO,
        onError: (Throwable) -> Unit = {},
        renew: suspend () -> Unit,
    ): Handle {
        require(intervalMs > 0L) { "Heartbeat interval must be positive: $intervalMs" }
        require(errorRetryDelayMs > 0L) { "Heartbeat errorRetryDelayMs must be positive: $errorRetryDelayMs" }
        require(maxConsecutiveErrors >= 1) { "Heartbeat maxConsecutiveErrors must be >= 1: $maxConsecutiveErrors" }
        require(stopTimeoutMs > 0L) { "Heartbeat stopTimeoutMs must be positive: $stopTimeoutMs" }
        val supervisor = SupervisorJob(parentContext[Job])
        val job = CoroutineScope(parentContext + dispatcher + supervisor).launch {
            var consecutiveErrors = 0
            var nextDelayMs = intervalMs
            try {
                while (isActive) {
                    delay(nextDelayMs)
                    try {
                        renew()
                        consecutiveErrors = 0
                        nextDelayMs = intervalMs
                    } catch (cancelled: CancellationException) {
                        throw cancelled
                    } catch (terminal: IllegalStateException) {
                        // Guard session itself is lost/invalidated; stop renewing immediately.
                        onError(terminal)
                        break
                    } catch (error: Throwable) {
                        onError(error)
                        consecutiveErrors++
                        if (consecutiveErrors >= maxConsecutiveErrors) {
                            break
                        }
                        nextDelayMs = minOf(intervalMs, errorRetryDelayMs)
                    }
                }
            } finally {
                supervisor.cancel()
            }
        }
        return Handle(supervisor, job, stopTimeoutMs)
    }
}
