package com.xayah.feature.main.cloud

import android.content.Context
import androidx.compose.material3.ExperimentalMaterial3Api
import com.xayah.core.data.repository.CloudRepository
import com.xayah.core.model.CloudType
import com.xayah.core.model.database.CloudEntity
import com.xayah.core.network.client.WebDAVClientImpl
import com.xayah.core.network.client.getCloud
import com.xayah.core.ui.material3.SnackbarDuration
import com.xayah.core.ui.material3.SnackbarType
import com.xayah.core.ui.viewmodel.BaseViewModel
import com.xayah.core.ui.viewmodel.IndexUiEffect
import com.xayah.core.ui.viewmodel.UiIntent
import com.xayah.core.ui.viewmodel.UiState
import com.xayah.core.util.LogUtil
import com.xayah.core.util.PackageMaintenanceGate
import com.xayah.core.util.PackageMaintenancePreview
import com.xayah.core.util.PackageRebaseCoordinator
import com.xayah.core.util.PackageGcCoordinator
import com.xayah.core.util.FileSnapshotChainUtil
import dagger.hilt.android.lifecycle.HiltViewModel
import dagger.hilt.android.qualifiers.ApplicationContext
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.withContext
import java.io.File
import javax.inject.Inject
import kotlin.coroutines.coroutineContext

data class IndexUiState(
    val isProcessing: Boolean,
    val maintenanceAccount: CloudEntity? = null,
    val maintenanceReport: String? = null,
    val maintenanceSavedPath: String? = null,
    val maintenanceRebasePlanId: String? = null,
    val gcAccount: CloudEntity? = null,
    val gcReport: String? = null,
    val gcSavedPath: String? = null,
    val gcPlanId: String? = null,
    val gcPlanAction: String? = null,
) : UiState

sealed class IndexUiIntent : UiIntent {
    data class TestConnection(val entity: CloudEntity) : IndexUiIntent()
    data class OpenMaintenancePreview(val entity: CloudEntity) : IndexUiIntent()
    data class PreviewMaintenance(val entity: CloudEntity, val packageName: String, val userId: Int, val keepLatest: Int?) : IndexUiIntent()
    data class ExecuteLogicalRebase(val entity: CloudEntity, val planId: String) : IndexUiIntent()
    data object ResetMaintenancePreview : IndexUiIntent()
    data object CloseMaintenancePreview : IndexUiIntent()
    data class OpenGcPreview(val entity: CloudEntity) : IndexUiIntent()
    data class PreviewGc(val entity: CloudEntity, val packageName: String, val userId: Int, val keepLatest: Int?,
        val graceMillis: Long, val protectedSnapshotIds: Set<String>, val protectedVersionDirs: Set<String>,
        val action: PackageGcCoordinator.Action) : IndexUiIntent()
    data class ExecuteGc(val entity: CloudEntity, val planId: String) : IndexUiIntent()
    data object ResetGcPreview : IndexUiIntent()
    data object CloseGcPreview : IndexUiIntent()
}

@ExperimentalMaterial3Api
@HiltViewModel
class IndexViewModel @Inject constructor(
    @ApplicationContext private val context: Context,
    private val cloudRepo: CloudRepository,
) : BaseViewModel<IndexUiState, IndexUiIntent, IndexUiEffect>(IndexUiState(isProcessing = false)) {
    private val previewMutex = Mutex()
    private var rebasePlan: PackageRebaseCoordinator.Plan? = null
    private var recoveryJournal: PackageRebaseCoordinator.Journal? = null
    private var gcPlan: PackageGcCoordinator.Plan? = null

    override suspend fun onEvent(state: IndexUiState, intent: IndexUiIntent) {
        when (intent) {
            is IndexUiIntent.OpenMaintenancePreview -> {
                if (!uiState.value.isProcessing && intent.entity.type == CloudType.WEBDAV) {
                    rebasePlan = null; recoveryJournal = null
                    gcPlan = null
                    emitState(uiState.value.copy(maintenanceAccount = intent.entity, maintenanceReport = null, maintenanceSavedPath = null, maintenanceRebasePlanId = null,
                        gcAccount = null, gcReport = null, gcSavedPath = null, gcPlanId = null, gcPlanAction = null))
                }
            }

            is IndexUiIntent.ResetMaintenancePreview -> {
                if (!uiState.value.isProcessing) {
                    rebasePlan = null; recoveryJournal = null
                    emitState(uiState.value.copy(maintenanceReport = null, maintenanceSavedPath = null, maintenanceRebasePlanId = null))
                }
            }

            is IndexUiIntent.CloseMaintenancePreview -> {
                if (!uiState.value.isProcessing) {
                    rebasePlan = null; recoveryJournal = null
                    emitState(uiState.value.copy(maintenanceAccount = null, maintenanceReport = null, maintenanceSavedPath = null, maintenanceRebasePlanId = null))
                }
            }

            is IndexUiIntent.PreviewMaintenance -> previewMaintenance(intent)
            is IndexUiIntent.ExecuteLogicalRebase -> executeLogicalRebase(intent)
            is IndexUiIntent.OpenGcPreview -> {
                if (!uiState.value.isProcessing && intent.entity.type == CloudType.WEBDAV) {
                    gcPlan = null; rebasePlan = null; recoveryJournal = null
                    emitState(uiState.value.copy(gcAccount = intent.entity, gcReport = null, gcSavedPath = null, gcPlanId = null, gcPlanAction = null,
                        maintenanceAccount = null, maintenanceReport = null, maintenanceSavedPath = null, maintenanceRebasePlanId = null))
                }
            }
            is IndexUiIntent.ResetGcPreview -> if (!uiState.value.isProcessing) {
                gcPlan = null
                emitState(uiState.value.copy(gcReport = null, gcSavedPath = null, gcPlanId = null, gcPlanAction = null))
            }
            is IndexUiIntent.CloseGcPreview -> if (!uiState.value.isProcessing) {
                gcPlan = null
                emitState(uiState.value.copy(gcAccount = null, gcReport = null, gcSavedPath = null, gcPlanId = null, gcPlanAction = null))
            }
            is IndexUiIntent.PreviewGc -> previewGc(intent)
            is IndexUiIntent.ExecuteGc -> executeGc(intent)

            is IndexUiIntent.TestConnection -> {
                emitState(state.copy(isProcessing = true))
                emitEffect(IndexUiEffect.DismissSnackbar)
                emitEffectOnIO(
                    IndexUiEffect.ShowSnackbar(
                        type = SnackbarType.Loading,
                        message = cloudRepo.getString(R.string.processing),
                        duration = SnackbarDuration.Indefinite,
                    )
                )
                runCatching {
                    val client = intent.entity.getCloud()
                    client.testConnection()
                    LogUtil.log { "Cloud" to "Test connection succeeded: ${intent.entity.type}, ${intent.entity.host}" }
                    emitEffect(IndexUiEffect.DismissSnackbar)
                    emitEffectOnIO(IndexUiEffect.ShowSnackbar(type = SnackbarType.Success, message = cloudRepo.getString(R.string.connection_established)))
                }.onFailure {
                    emitEffect(IndexUiEffect.DismissSnackbar)
                    LogUtil.log { "Cloud" to "Test connection failed: ${intent.entity.type}, ${intent.entity.host}, $it" }
                    if (it.localizedMessage != null)
                        emitEffectOnIO(IndexUiEffect.ShowSnackbar(type = SnackbarType.Error, message = it.localizedMessage!!, duration = SnackbarDuration.Long))
                }
                emitState(state.copy(isProcessing = false))
            }
        }
    }

    private suspend fun previewMaintenance(intent: IndexUiIntent.PreviewMaintenance) {
        if (uiState.value.isProcessing || !previewMutex.tryLock()) return
        var previewStarted = false
        var cancelled = false
        try {
            if (intent.entity.type != CloudType.WEBDAV || uiState.value.maintenanceAccount != intent.entity) return
            previewStarted = true
            rebasePlan = null; recoveryJournal = null
            emitState(uiState.value.copy(isProcessing = true, maintenanceReport = null, maintenanceSavedPath = null, maintenanceRebasePlanId = null))
            var lease: AutoCloseable? = null
            var reportToShow: String? = null
            var savedPath: String? = null
            try {
                lease = PackageMaintenanceGate.acquire(context.cacheDir, "manual maintenance preview")
                val client = intent.entity.getCloud() as WebDAVClientImpl
                var logicalReport = ""
                var executableId: String? = null
                val plan = try {
                    client.connect()
                    val operationContext = coroutineContext
                    val reader = client.maintenanceReader(intent.entity.remote)
                    val coordinator = PackageRebaseCoordinator(reader, { operationContext.ensureActive() })
                    val isolated = runCatching {
                        client.rebaseStore(intent.entity.remote, context.applicationInfo.flags and android.content.pm.ApplicationInfo.FLAG_DEBUGGABLE != 0).requireIsolation()
                    }.isSuccess
                    val request = PackageMaintenancePreview.Request(remote = intent.entity.remote, packageName = intent.packageName,
                        userId = intent.userId, keepLatest = intent.keepLatest,
                        capability = if (isolated) PackageMaintenancePreview.Capability.VERIFIED else PackageMaintenancePreview.Capability.UNKNOWN)
                    val scope = FileSnapshotChainUtil.packagesRoot(intent.entity.remote, intent.packageName, intent.userId)
                    val pending = if (intent.entity.remote in setOf("codex-phase3-isolated", "codex-phase4-isolated")) coordinator.pending(scope) else emptyList()
                    val graph = PackageMaintenancePreview(reader) { operationContext.ensureActive() }.preview(request)
                    if (pending.isNotEmpty()) {
                        recoveryJournal = pending.first()
                        logicalReport = "\n检测到未完成事务 ${pending.first().planId} / ${pending.first().state}。手动二次确认后仅复原记录中的旧head，保留所有云端对象。"
                        if (isolated) executableId = pending.first().planId
                    } else if (graph.complete) {
                        try {
                            rebasePlan = coordinator.prepare(request)
                            logicalReport = "\n" + rebasePlan!!.renderText()
                            if (isolated) executableId = rebasePlan!!.planId
                        } catch (failure: Exception) { logicalReport = "\n逻辑合并：${failure.message}" }
                    }
                    if (!isolated) logicalReport += "\n真实/未知目录执行硬锁，只有只读预览可用。"
                    emitState(uiState.value.copy(maintenanceRebasePlanId = executableId))
                    graph
                } finally {
                    client.disconnect()
                }
                coroutineContext.ensureActive()
                val report = (plan.renderText() + logicalReport).replace("\r\n", "\n")
                coroutineContext.ensureActive()
                val directory = File(context.filesDir, "maintenance-previews")
                check(directory.isDirectory || directory.mkdirs()) { "Cannot create local preview directory" }
                val safeId = plan.planId.take(80).replace(Regex("[^A-Za-z0-9_-]"), "_")
                val saved = File.createTempFile("plan-$safeId-", ".txt", directory)
                saved.writeText(report, Charsets.UTF_8)
                coroutineContext.ensureActive()
                LogUtil.log { "MaintenancePreview" to report }
                reportToShow = report
                savedPath = saved.path
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                val report = context.getString(R.string.maintenance_preview_failed, e.message ?: e.javaClass.simpleName)
                LogUtil.log { "MaintenancePreview" to report }
                reportToShow = report
            } finally {
                runCatching { lease?.close() }.onFailure { failure ->
                    LogUtil.log { "MaintenancePreview" to "Failed to release local maintenance gate: ${failure.message}" }
                }
            }
            emitState(uiState.value.copy(isProcessing = false, maintenanceReport = reportToShow, maintenanceSavedPath = savedPath))
        } catch (e: CancellationException) {
            cancelled = true
            throw e
        } finally {
            try {
                if (previewStarted) withContext(NonCancellable) {
                    if (uiState.value.isProcessing && uiState.value.maintenanceAccount == intent.entity) {
                        emitState(uiState.value.copy(
                            isProcessing = false,
                            maintenanceReport = if (cancelled) context.getString(R.string.maintenance_preview_cancelled) else uiState.value.maintenanceReport,
                        ))
                    }
                }
            } finally {
                previewMutex.unlock()
            }
        }
    }

    private suspend fun executeLogicalRebase(intent: IndexUiIntent.ExecuteLogicalRebase) {
        if (uiState.value.isProcessing || uiState.value.maintenanceAccount != intent.entity ||
            uiState.value.maintenanceRebasePlanId != intent.planId || !previewMutex.tryLock()) return
        var lease: AutoCloseable? = null
        val client = intent.entity.getCloud() as? WebDAVClientImpl
        try {
            emitState(uiState.value.copy(isProcessing = true, maintenanceRebasePlanId = null))
            lease = PackageMaintenanceGate.acquire(context.cacheDir, "manual logical rebase")
            requireNotNull(client).connect()
            val transfers = client.measureTransfers()
            val job = coroutineContext
            val writer = client.rebaseStore(intent.entity.remote, context.applicationInfo.flags and android.content.pm.ApplicationInfo.FLAG_DEBUGGABLE != 0)
            writer.requireIsolation()
            val coordinator = PackageRebaseCoordinator(writer, { job.ensureActive() })
            val result = recoveryJournal?.takeIf { it.planId == intent.planId }?.let { coordinator.recover(it, writer) }
                ?: coordinator.execute(requireNotNull(rebasePlan).also { require(it.planId == intent.planId) }, writer)
            val report = "实验维护：手动二次确认已完成；真实目录执行继续锁定。\n" + result.renderText() + "\n实际传输：" + transfers()
            val directory = File(context.filesDir, "maintenance-previews").apply { mkdirs() }
            val file = File(directory, "rebase-${intent.planId}.txt").apply { writeText(report, Charsets.UTF_8) }
            LogUtil.log { "LogicalRebase" to report }
            emitState(uiState.value.copy(maintenanceReport = report, maintenanceSavedPath = file.path))
        } catch (error: CancellationException) { throw error }
        catch (error: Exception) {
            val report = "逻辑合并/事务恢复中止，隔离/删除 0；计划 ${intent.planId}；失败原因：${error.message}。旧清单与对象全部保留。"
            LogUtil.log { "LogicalRebase" to report }
            emitState(uiState.value.copy(maintenanceReport = report))
        } finally {
            withContext(NonCancellable) {
                try { client?.disconnect() } finally { lease?.close() }
                rebasePlan = null; recoveryJournal = null
                emitState(uiState.value.copy(isProcessing = false, maintenanceRebasePlanId = null))
            }
            previewMutex.unlock()
        }
    }

    private suspend fun previewGc(intent: IndexUiIntent.PreviewGc) {
        if (uiState.value.isProcessing || !previewMutex.tryLock()) return
        var lease: AutoCloseable? = null
        var client: WebDAVClientImpl? = null
        try {
            if (intent.entity.type != CloudType.WEBDAV || uiState.value.gcAccount != intent.entity) return
            gcPlan = null
            emitState(uiState.value.copy(isProcessing = true, gcReport = null, gcSavedPath = null, gcPlanId = null, gcPlanAction = null))
            lease = PackageMaintenanceGate.acquire(context.cacheDir, "manual GC dry-run ${intent.action}")
            val activeClient = intent.entity.getCloud() as WebDAVClientImpl
            client = activeClient
            activeClient.connect()
            val transfers = activeClient.measureTransfers()
            val job = coroutineContext
            val isolated = runCatching {
                activeClient.gcStore(intent.entity.remote, context.applicationInfo.flags and android.content.pm.ApplicationInfo.FLAG_DEBUGGABLE != 0).requireIsolation()
            }.isSuccess
            val request = PackageGcCoordinator.Request(PackageMaintenancePreview.Request(remote = intent.entity.remote,
                packageName = intent.packageName, userId = intent.userId, keepLatest = intent.keepLatest,
                protectedSnapshotIds = intent.protectedSnapshotIds,
                capability = if (isolated) PackageMaintenancePreview.Capability.VERIFIED else PackageMaintenancePreview.Capability.UNKNOWN,
                triggerReason = "手动 GC 只读预览 ${intent.action}"), intent.graceMillis, intent.protectedVersionDirs)
            val plan = PackageGcCoordinator(activeClient.maintenanceReader(intent.entity.remote), { job.ensureActive() }).prepare(request, intent.action)
            gcPlan = plan
            val report = plan.renderText() + "\n实际传输：" + transfers()
            val path = saveGcReport(plan.planId, "preview", report)
            emitState(uiState.value.copy(gcReport = report, gcSavedPath = path,
                gcPlanId = plan.planId.takeIf { isolated && plan.complete && plan.executionAllowed }, gcPlanAction = plan.action.name))
        } catch (error: CancellationException) { throw error }
        catch (error: Exception) {
            val report = "GC 只读预览中止，未执行隔离或删除；失败原因：${error.message ?: error.javaClass.simpleName}"
            LogUtil.log { "PackagesGC" to report }
            emitState(uiState.value.copy(gcReport = report, gcPlanId = null))
        } finally {
            try {
                withContext(NonCancellable) {
                    releaseGcResources(client, lease)
                    emitState(uiState.value.copy(isProcessing = false))
                }
            } finally { previewMutex.unlock() }
        }
    }

    private suspend fun executeGc(intent: IndexUiIntent.ExecuteGc) {
        if (uiState.value.isProcessing || uiState.value.gcAccount != intent.entity || uiState.value.gcPlanId != intent.planId || !previewMutex.tryLock()) return
        var lease: AutoCloseable? = null
        var client: WebDAVClientImpl? = null
        try {
            val plan = requireNotNull(gcPlan).also { require(it.planId == intent.planId && it.complete && it.executionAllowed) }
            emitState(uiState.value.copy(isProcessing = true, gcPlanId = null))
            lease = PackageMaintenanceGate.acquire(context.cacheDir, "manual GC ${plan.action} plan ${plan.planId}")
            val activeClient = intent.entity.getCloud() as WebDAVClientImpl
            client = activeClient
            activeClient.connect()
            val transfers = activeClient.measureTransfers()
            val writer = activeClient.gcStore(intent.entity.remote, context.applicationInfo.flags and android.content.pm.ApplicationInfo.FLAG_DEBUGGABLE != 0)
            writer.requireIsolation()
            val job = coroutineContext
            val result = PackageGcCoordinator(writer, { job.ensureActive() }).execute(plan, writer)
            val report = "实验 GC：手动二次确认已完成；真实目录执行继续锁定。\n" + result.renderText() + "\n实际传输：" + transfers()
            val path = saveGcReport(plan.planId, "execution", report)
            emitState(uiState.value.copy(gcReport = report, gcSavedPath = path))
        } catch (error: CancellationException) { throw error }
        catch (error: Exception) {
            val report = "GC 执行中止；计划 ${intent.planId}；失败原因：${error.message ?: error.javaClass.simpleName}。不继续清理其他对象，请重新预览并核对维护记录中的逐项结果。"
            LogUtil.log { "PackagesGC" to report }
            emitState(uiState.value.copy(gcReport = report))
        } finally {
            try {
                withContext(NonCancellable) {
                    releaseGcResources(client, lease)
                    gcPlan = null
                    emitState(uiState.value.copy(isProcessing = false, gcPlanId = null))
                }
            } finally { previewMutex.unlock() }
        }
    }

    private fun saveGcReport(planId: String, stage: String, report: String): String {
        val directory = File(context.filesDir, "maintenance-previews")
        check(directory.isDirectory || directory.mkdirs()) { "无法创建本机维护报告目录" }
        require(planId.matches(Regex("[A-Za-z0-9_-]{1,128}")))
        val file = File(directory, "gc-$planId-$stage.txt")
        file.writeText(report.replace("\r\n", "\n"), Charsets.UTF_8)
        LogUtil.log { "PackagesGC" to report }
        return file.path
    }

    private fun releaseGcResources(client: WebDAVClientImpl?, lease: AutoCloseable?) {
        runCatching { client?.disconnect() }.onFailure { LogUtil.log { "PackagesGC" to "断开只读连接失败：${it.message}" } }
        runCatching { lease?.close() }.onFailure { LogUtil.log { "PackagesGC" to "释放本机互斥锁失败：${it.message}" } }
    }

    private val _accounts: Flow<List<CloudEntity>> = cloudRepo.clouds.flowOnIO()
    val accounts: StateFlow<List<CloudEntity>> = _accounts.stateInScope(listOf())
}
