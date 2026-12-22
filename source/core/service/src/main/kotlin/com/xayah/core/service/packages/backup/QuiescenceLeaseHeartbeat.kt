package com.xayah.core.service.packages.backup

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableJob
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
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

    class Handle internal constructor(
        private val supervisor: CompletableJob,
        private val job: Job,
    ) {
        val isActive: Boolean
            get() = job.isActive

        suspend fun stop() {
            try {
                job.cancelAndJoin()
            } finally {
                supervisor.cancel()
            }
        }
    }

    fun start(
        parentContext: CoroutineContext,
        intervalMs: Long = DEFAULT_INTERVAL_MS,
        dispatcher: CoroutineContext = Dispatchers.IO,
        onError: (Throwable) -> Unit = {},
        renew: suspend () -> Unit,
    ): Handle {
        require(intervalMs > 0L) { "Heartbeat interval must be positive: $intervalMs" }
        val supervisor = SupervisorJob(parentContext[Job])
        val job = CoroutineScope(parentContext + dispatcher + supervisor).launch {
            while (isActive) {
                delay(intervalMs)
                try {
                    renew()
                } catch (cancelled: CancellationException) {
                    throw cancelled
                } catch (error: Throwable) {
                    onError(error)
                    break
                }
            }
        }
        return Handle(supervisor, job)
    }
}
