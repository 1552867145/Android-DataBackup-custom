package com.xayah.core.work.workers

import android.content.Context
import androidx.hilt.work.HiltWorker
import androidx.work.CoroutineWorker
import androidx.work.WorkerParameters
import com.xayah.core.data.repository.AppsRepo
import com.xayah.core.data.repository.FilesRepo
import com.xayah.core.data.repository.ScheduleRepository
import com.xayah.core.data.repository.TaskRepository
import com.xayah.core.model.ScheduleScope
import com.xayah.core.model.OperationState
import com.xayah.core.model.database.ScheduleEntity
import com.xayah.core.model.includeApps
import com.xayah.core.model.includeFiles
import com.xayah.core.service.AbstractProcessingServiceProxy
import com.xayah.core.service.BackupSelectionScope
import com.xayah.core.service.medium.backup.ProcessingServiceProxyLocalImpl as MediumBackupProxy
import com.xayah.core.service.packages.backup.ProcessingServiceProxyLocalImpl as PackagesBackupProxy
import com.xayah.core.util.NotificationUtil
import com.xayah.core.util.command.BaseUtil
import com.xayah.core.util.withLog
import com.xayah.core.work.R
import com.xayah.core.work.WorkManagerInitializer
import dagger.assisted.Assisted
import dagger.assisted.AssistedInject
import kotlinx.coroutines.flow.first
import java.io.IOException

/**
 * 定时备份执行器。两种模式：
 * - 计划模式（默认）：按 scheduleId 读库执行，无论成败都自我重排下一次（否则计划静默死掉）。
 * - 一键模式（KEY_ONE_SHOT）：范围由 inputData 指定，不读库、不重排。
 * 执行条件（充电/电量/非计费网络）由 WorkManager Constraints 表达，条件不满足时系统自动顺延。
 * 与手动备份/其他计划串行：由 [ScheduledBackupCoordinator] 原子串行化忙检查、范围只读解析与任务初始化，
 * 绝不改写全局手动备份勾选；检测到处理中任务时 Result.retry()（走退避策略）。
 */
@HiltWorker
internal class ScheduledBackupWorker @AssistedInject constructor(
    @Assisted private val appContext: Context,
    @Assisted workerParams: WorkerParameters,
    private val scheduleRepo: ScheduleRepository,
    private val appsRepo: AppsRepo,
    private val filesRepo: FilesRepo,
    private val taskRepo: TaskRepository,
    private val packagesBackupProxy: PackagesBackupProxy,
    private val mediumBackupProxy: MediumBackupProxy,
    private val coordinator: ScheduledBackupCoordinator,
) : CoroutineWorker(appContext, workerParams) {
    override suspend fun doWork(): Result {
        val oneShot = inputData.getBoolean(KEY_ONE_SHOT, false)
        val scope: ScheduleScope
        var schedule: ScheduleEntity? = null
        if (oneShot) {
            scope = inputData.getString(KEY_SCOPE)?.let { runCatching { ScheduleScope.valueOf(it) }.getOrNull() }
                ?: ScheduleScope.APPS_ALL_FILES
        } else {
            val scheduleId = inputData.getLong(KEY_SCHEDULE_ID, -1L)
            if (scheduleId < 0L) return Result.failure()
            schedule = scheduleRepo.query(scheduleId) ?: return Result.failure()
            if (schedule.enabled.not()) return Result.failure()
            scope = schedule.scope
        }

        val phases = buildList {
            if (scope.includeApps) {
                val selected = schedule?.selectedPackages.orEmpty()
                add(
                    buildPhaseSpec(
                        proxy = packagesBackupProxy,
                        label = "应用",
                        resolveScope = {
                            BackupSelectionScope.ExplicitPackages(appsRepo.resolvePackagesForSchedule(selected))
                        },
                    )
                )
            }
            if (scope.includeFiles) {
                add(
                    buildPhaseSpec(
                        proxy = mediumBackupProxy,
                        label = "文件",
                        resolveScope = {
                            BackupSelectionScope.ExplicitMedia(filesRepo.resolveFilesForSchedule())
                        },
                    )
                )
            }
        }

        val outcome = coordinator.executeSerialized(
            hasProcessingTask = { taskRepo.hasProcessingTask() },
            onAdmitted = {
                // Worker 可能是进程冷启动的入口（WorkManager 拉起进程，无 Activity），
                // 必须先完成环境初始化（LogUtil + Shell/EnvInitializer），否则 root 命令全走
                // 无初始化的默认 shell（zstd not found / tar Unknown option / 无日志，2026-09-06 实锤）。
                // 重入无害：主 shell 已存在时 setDefaultBuilder 抛错被 runCatching 接住跳过。
                BaseUtil.initializeEnvironment(appContext)
            },
            phases = phases,
        )

        val result = when (outcome) {
            // 与手动备份/其他计划串行：退避重试，不丢任务，也不破坏任何已有任务范围
            ScheduledBackupCoordinator.Outcome.Busy -> return Result.retry()
            is ScheduledBackupCoordinator.Outcome.Executed -> outcome.result.withLog()
        }

        // 计划模式：无条件重排下一次（schedule.nextTriggerAt 已被 markTriggered 刷新）
        if (oneShot.not()) {
            scheduleRepo.markTriggered(schedule!!.id)
            scheduleRepo.query(schedule.id)?.let { WorkManagerInitializer.scheduleBackup(appContext, it) }
        }

        val title = if (result.isSuccess) appContext.getString(R.string.schedule_done) else appContext.getString(R.string.schedule_failed)
        val content = buildString {
            append(schedule?.name ?: appContext.getString(R.string.one_click_backup))
            result.exceptionOrNull()?.message?.let { append("\n").append(it.take(400)) }
        }
        val builder = NotificationUtil.getProgressNotificationBuilder(appContext)
        NotificationUtil.notify(
            context = appContext,
            builder = builder,
            title = title,
            content = content,
            ongoing = false,
        )

        return if (result.isSuccess) Result.success() else Result.failure()
    }

    private fun buildPhaseSpec(
        proxy: AbstractProcessingServiceProxy,
        label: String,
        resolveScope: suspend () -> BackupSelectionScope,
    ) = ScheduledBackupCoordinator.PhaseSpec(
        label = label,
        resolveScope = resolveScope,
        initialize = { selectionScope -> proxy.initialize(selectionScope) },
        runInitialized = { taskId -> runInitializedBackup(proxy, taskId, label) },
        cleanup = { taskId, failedBeforeCompletion ->
            if (failedBeforeCompletion && taskId != null) {
                runCatching { taskRepo.markTaskNotProcessing(taskId) }.withLog()
            }
            // taskId == null 表示未能成功接管该服务实例（例如服务已被手动任务占用而抛 ProcessingServiceBusyException，
            // 或第二阶段启动前检测到外部任务），此时仅解绑自身连接，绝不取消他人通知或调用 stopSelf 干扰正在运行的任务。
            val ownedService = taskId != null
            proxy.destroyService(clearNotification = ownedService, stopService = ownedService)
        },
    )

    private suspend fun runInitializedBackup(proxy: AbstractProcessingServiceProxy, taskId: Long, label: String) {
        proxy.preprocessing()
        proxy.processing()
        proxy.postProcessing()
        val task = taskRepo.queryTaskFlow(taskId).first()
            ?: throw IOException("${label}备份任务 $taskId 缺失，不能确认成功")
        val failedPhases = taskRepo.queryProcessingInfoFlow(taskId).first().filter { it.state == OperationState.ERROR }
        if (task.isProcessing || task.failureCount > 0 || task.successCount != task.totalCount || failedPhases.isNotEmpty()) {
            val reasons = failedPhases.joinToString("；") { "${it.title}: ${it.log.take(300)}" }
            throw IOException("${label}备份任务 $taskId 未完整完成：成功 ${task.successCount}/${task.totalCount}，失败 ${task.failureCount}，失败阶段 ${failedPhases.size}。$reasons")
        }
    }

    companion object {
        const val KEY_SCHEDULE_ID = "scheduleId"
        const val KEY_ONE_SHOT = "oneShot"
        const val KEY_SCOPE = "scope"
    }
}
