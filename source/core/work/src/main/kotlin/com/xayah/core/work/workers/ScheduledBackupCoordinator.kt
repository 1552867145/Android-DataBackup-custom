package com.xayah.core.work.workers

import com.xayah.core.service.BackupSelectionScope
import com.xayah.core.service.ProcessingServiceBusyException
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import java.io.IOException
import javax.inject.Inject
import javax.inject.Singleton

/**
 * 定时备份并发串行协调器（进程级单例）：
 * 1. 通过 [admissionMutex] 将 `hasProcessingTask()` 检查、目标范围只读解析与任务初始化（含写入 `isProcessing = true`）
 *    包裹为原子临界区，杜绝多个不同 unique-work 名称的定时计划同时通过检查或互相覆盖范围。
 * 2. 通过 [activeRun] 在整次计划（含应用 + 文件两阶段）生命周期内持有独占租约，防止第二条计划在两阶段间隙插队或复用同一绑定服务实例。
 * 3. 若初始化后尚未正常完成即异常或取消，在 [NonCancellable] 上下文中保证服务销毁与 `isProcessing` 清理，且不会重复清理。
 */
@Singleton
class ScheduledBackupCoordinator @Inject constructor() {
    data class PhaseSpec(
        val label: String,
        val resolveScope: suspend () -> BackupSelectionScope,
        val initialize: suspend (BackupSelectionScope) -> Long,
        val runInitialized: suspend (Long) -> Unit,
        val cleanup: suspend (taskId: Long?, failedBeforeCompletion: Boolean) -> Unit,
    )

    sealed interface Outcome {
        data object Busy : Outcome
        data class Executed(val result: Result<Unit>) : Outcome
    }

    private val admissionMutex = Mutex()
    private var activeRun: Boolean = false

    suspend fun executeSerialized(
        hasProcessingTask: suspend () -> Boolean,
        onAdmitted: suspend () -> Unit = {},
        phases: List<PhaseSpec>,
    ): Outcome {
        if (phases.isEmpty()) {
            val busy = admissionMutex.withLock {
                activeRun || hasProcessingTask()
            }
            return if (busy) Outcome.Busy else Outcome.Executed(Result.success(Unit))
        }

        var admitted = false
        var firstTaskId: Long? = null
        var firstPhaseCompleted = false
        var firstPhaseCleanedUp = false
        try {
            val initFailure: Throwable? = admissionMutex.withLock {
                if (activeRun || hasProcessingTask()) {
                    return Outcome.Busy
                }
                activeRun = true
                admitted = true
                try {
                    onAdmitted()
                    val scope = phases[0].resolveScope()
                    firstTaskId = phases[0].initialize(scope)
                    null
                } catch (t: Throwable) {
                    if (t is CancellationException) throw t
                    if (t is ProcessingServiceBusyException) return Outcome.Busy
                    t
                }
            }
            if (initFailure != null) {
                return Outcome.Executed(Result.failure(initFailure))
            }

            val result = runCatching {
                try {
                    phases[0].runInitialized(firstTaskId!!)
                    firstPhaseCompleted = true
                } finally {
                    withContext(NonCancellable) {
                        if (!firstPhaseCleanedUp) {
                            firstPhaseCleanedUp = true
                            phases[0].cleanup(firstTaskId, !firstPhaseCompleted)
                        }
                    }
                }
                for (index in 1 until phases.size) {
                    val phase = phases[index]
                    var phaseTaskId: Long? = null
                    var completedNormally = false
                    try {
                        phaseTaskId = admissionMutex.withLock {
                            if (hasProcessingTask()) {
                                throw IOException("${phase.label}备份启动前检测到其他处理中任务，已中止以避免并发冲突")
                            }
                            val scope = phase.resolveScope()
                            phase.initialize(scope)
                        }
                        phase.runInitialized(phaseTaskId)
                        completedNormally = true
                    } finally {
                        withContext(NonCancellable) {
                            phase.cleanup(phaseTaskId, !completedNormally)
                        }
                    }
                }
            }.onFailure { if (it is CancellationException) throw it }

            return Outcome.Executed(result)
        } finally {
            if (admitted) {
                withContext(NonCancellable) {
                    if (!firstPhaseCleanedUp) {
                        firstPhaseCleanedUp = true
                        runCatching { phases[0].cleanup(firstTaskId, !firstPhaseCompleted) }
                    }
                    admissionMutex.withLock {
                        activeRun = false
                    }
                }
            }
        }
    }
}
