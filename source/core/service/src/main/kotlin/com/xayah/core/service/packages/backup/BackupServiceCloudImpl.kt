package com.xayah.core.service.packages.backup

import com.xayah.core.data.repository.CloudRepository
import com.xayah.core.data.repository.PackageRepository
import com.xayah.core.data.repository.TaskRepository
import com.xayah.core.database.dao.PackageDao
import com.xayah.core.database.dao.TaskDao
import com.xayah.core.datastore.readCloudPkgOnlyDir
import com.xayah.core.model.DataType
import com.xayah.core.model.OpType
import com.xayah.core.model.OperationState
import com.xayah.core.model.TaskType
import com.xayah.core.model.database.CloudEntity
import com.xayah.core.model.database.PackageEntity
import com.xayah.core.model.database.preserveArchiveRelativeDir
import com.xayah.core.model.database.ProcessingInfoEntity
import com.xayah.core.model.database.TaskDetailPackageEntity
import com.xayah.core.model.database.TaskEntity
import com.xayah.core.model.util.get
import com.xayah.core.network.client.CloudClient
import com.xayah.core.util.SnapshotRemoteStore
import com.xayah.core.service.util.PackagesSnapshotBackupUtil
import com.xayah.core.util.FileSnapshotChainUtil
import com.xayah.core.util.SnapshotCommitCoordinator
import com.xayah.core.rootservice.service.RemoteRootService
import com.xayah.core.service.util.CommonBackupUtil
import com.xayah.core.service.util.IncrementalBackupUtil
import com.xayah.core.service.util.IncrementalContext
import com.xayah.core.service.util.PackagesBackupUtil
import com.xayah.core.util.DateUtil
import com.xayah.core.util.PathUtil
import com.xayah.core.util.PackageMaintenanceGate
import com.xayah.core.util.PostProcessingUploadTracker
import dagger.hilt.android.AndroidEntryPoint
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import java.io.File
import java.util.UUID
import javax.inject.Inject
import kotlin.coroutines.coroutineContext

@AndroidEntryPoint
internal class BackupServiceCloudImpl @Inject constructor() : AbstractBackupService() {
    override val mTAG: String = "BackupServiceCloudImpl"

    @Inject
    override lateinit var mRootService: RemoteRootService

    @Inject
    override lateinit var mPathUtil: PathUtil

    @Inject
    override lateinit var mCommonBackupUtil: CommonBackupUtil

    @Inject
    override lateinit var mTaskDao: TaskDao

    @Inject
    override lateinit var mTaskRepo: TaskRepository

    override val mTaskEntity by lazy {
        TaskEntity(
            id = 0,
            opType = OpType.BACKUP,
            taskType = TaskType.PACKAGE,
            startTimestamp = mStartTimestamp,
            endTimestamp = mEndTimestamp,
            backupDir = mRootDir,
            isProcessing = true,
        )
    }

    override suspend fun onTargetDirsCreated() {
        var phase = false
        try {
            mCloudRepo.getClient(mSelectionScope.cloudName?.ifBlank { null }).also { (c, e) ->
                mCloudEntity = e
                mClient = c
            }
            if (mClient is SnapshotRemoteStore) {
                phase = beginMaintenancePhase(requireLease = false)
                val lease = PackageMaintenanceGate.acquire(mContext.cacheDir, "Snapshot packages backup task ${mTaskEntity.id}")
                synchronized(maintenanceStateLock) { maintenanceLease = lease }
                log { "Local maintenance gate acquired for snapshot packages backup." }
            }

            mRemotePath = mCloudEntity.remote
            mRemoteAppsDir = mPathUtil.getCloudRemoteAppsDir(mRemotePath)
            mRemoteConfigsDir = mPathUtil.getCloudRemoteConfigsDir(mRemotePath)
            mHasAnyPackageMutation = false
            mTaskEntity.update(cloud = mCloudEntity.name, backupDir = mRemotePath)
            mPkgOnlyDir = mContext.readCloudPkgOnlyDir().first()
            if (mPkgOnlyDir) log { "Cloud pkg-only dir name is enabled, uploading with legacy (package name only) directory names." }

            log { "Trying to create: $mRemoteAppsDir." }
            log { "Trying to create: $mRemoteConfigsDir." }
            mClient.mkdirRecursively(mRemoteAppsDir)
            mClient.mkdirRecursively(mRemoteConfigsDir)
        } catch (e: Throwable) {
            maintenanceInitializationFailure = e.message ?: e.javaClass.simpleName
            releaseMaintenanceLease()
            if (::mClient.isInitialized && mClient is SnapshotRemoteStore) runCatching { mClient.disconnect() }
            throw e
        } finally {
            if (phase) endMaintenancePhase()
        }
    }

    private fun requireMaintenanceLease() {
        if (!::mClient.isInitialized && maintenanceInitializationFailure != null) {
            error("Cloud target initialization failed: $maintenanceInitializationFailure")
        }
        if (::mClient.isInitialized && mClient is SnapshotRemoteStore) {
            synchronized(maintenanceStateLock) {
                check(!maintenanceDestroyRequested && maintenanceLease != null) {
                    "Snapshot packages backup blocked: local maintenance gate is not held or service was stopped. ${maintenanceInitializationFailure.orEmpty()}"
                }
            }
        }
    }

    override suspend fun onProcessing() {
        var phase = false
        try {
            // The base preprocessing records failures and continues. A failed gate must stop writes.
            try {
                phase = beginMaintenancePhase()
            } catch (e: IllegalStateException) {
                val reason = e.message ?: "WebDAV packages backup blocked by local maintenance gate"
                maintenanceInitializationFailure = reason
                log { reason }
                mPkgEntities.forEach { pkg ->
                    pkg.update(dataType = DataType.PACKAGE_USER, state = OperationState.ERROR, log = reason)
                    pkg.update(state = OperationState.ERROR)
                }
                mTaskEntity.update(totalCount = mPkgEntities.size, successCount = 0, failureCount = mPkgEntities.size)
                return
            }
            super.onProcessing()
        } catch (e: Throwable) {
            releaseMaintenanceLease()
            throw e
        } finally {
            if (phase) endMaintenancePhase()
        }
    }

    override suspend fun beforePostProcessing() {
        try {
            requireMaintenanceLease()
        } catch (e: IllegalStateException) {
            log { "Skipping WebDAV cloud postprocessing: ${e.message}" }
            return
        }
        super.beforePostProcessing()
    }

    override suspend fun onPostProcessing(entity: ProcessingInfoEntity) {
        var phase = false
        try {
            try {
                phase = beginMaintenancePhase()
            } catch (e: IllegalStateException) {
                entity.update(state = OperationState.ERROR, progress = 1f, log = "Cloud postprocessing skipped: ${e.message}")
                return
            }
            super.onPostProcessing(entity)
        } catch (e: Throwable) {
            releaseMaintenanceLease()
            throw e
        } finally {
            if (phase) endMaintenancePhase()
        }
    }

    override suspend fun afterPostProcessing() {
        var phase = false
        try {
            // This includes the existing preserved-version cleanup after clear()/disconnect().
            try {
                phase = beginMaintenancePhase()
            } catch (e: IllegalStateException) {
                log { "Skipping WebDAV completion and preserved-version cleanup: ${e.message}" }
                return
            }
            super.afterPostProcessing()
        } finally {
            releaseMaintenanceLease()
            if (phase) endMaintenancePhase()
        }
    }

    override fun onDestroy() {
        try {
            val idle = synchronized(maintenanceStateLock) {
                maintenanceDestroyRequested = true
                maintenanceActiveCalls == 0
            }
            // stopSelf does not cancel the caller's coroutine. Keep its lease until it exits.
            if (idle) releaseMaintenanceLease()
        } finally {
            super.onDestroy()
        }
    }

    private fun beginMaintenancePhase(requireLease: Boolean = true): Boolean {
        if (requireLease && !::mClient.isInitialized && maintenanceInitializationFailure != null) {
            error("Cloud target initialization failed: $maintenanceInitializationFailure")
        }
        if (!::mClient.isInitialized || mClient !is SnapshotRemoteStore) return false
        synchronized(maintenanceStateLock) {
            check(!maintenanceDestroyRequested) { "WebDAV packages backup service was stopped" }
            if (requireLease) requireMaintenanceLease()
            maintenanceActiveCalls++
        }
        return true
    }

    private fun endMaintenancePhase() {
        val release = synchronized(maintenanceStateLock) {
            maintenanceActiveCalls--
            maintenanceDestroyRequested && maintenanceActiveCalls == 0
        }
        if (release) releaseMaintenanceLease()
    }

    private fun releaseMaintenanceLease() {
        val lease = synchronized(maintenanceStateLock) {
            maintenanceLease.also { maintenanceLease = null }
        } ?: return
        runCatching { lease.close() }.onFailure { failure ->
            log { "Failed to release local maintenance gate: ${failure.message}" }
        }
    }

    private fun getRemoteAppDir(archivesRelativeDir: String) = "${mRemoteAppsDir}/${archivesRelativeDir}"

    // WebDAV 非 404 会抛异常，FTP 断连可能静默返回 false；无法确认存在时一律按不存在处理，
    // 让增量判定保守退化为全量备份，绝不因探测失败漏传。
    private fun remoteExists(path: String): Boolean =
        runCatching { mClient.exists(path) }.getOrDefault(false)

    // 「云端目录名不含中文」开关：开启后云端目录走 legacyArchivesRelativeDir（纯包名），
    // 避免不支持 UTF-8 文件名的 FTP/网盘服务器出现乱码目录甚至上传失败。本地目录名不受影响。
    override suspend fun resolveArchiveRelativeDir(p: PackageEntity): String =
        if (mPkgOnlyDir) p.legacyArchivesRelativeDir else p.archivesRelativeDir

    override suspend fun onAppDirCreated(archivesRelativeDir: String): Boolean = runCatchingOnService {
        mClient.mkdirRecursively(getRemoteAppDir(archivesRelativeDir))
    }

    /**
     * 云端同样支持增量，但必须基于远端 manifest 判定（[mRemoteIncremental] = true）。
     * 未变化类型若已随 preserve 归档，则从远端保护版本迁回新主目录，不重新打包上传。
     */
    override val mIncrementalEnabled: Boolean = true
    override val mRemoteIncremental: Boolean = true
    override fun startPackageMetrics(): (() -> String)? {
        snapshots.clearPreflight()
        return (mClient as? SnapshotRemoteStore)?.measureTransfers()
    }
    override val usePackageSnapshots: Boolean get() = mClient is SnapshotRemoteStore

    @Inject
    lateinit var snapshots: PackagesSnapshotBackupUtil

    override suspend fun allRemoteUnchanged(p: PackageEntity, unchanged: Set<DataType>): Boolean {
        val store = mClient as? SnapshotRemoteStore ?: return super.allRemoteUnchanged(p, unchanged)
        if (with(mPackagesBackupUtil) { p.getDataSelected(DataType.PACKAGE_APK) } && DataType.PACKAGE_APK !in unchanged) return false
        return snapshots.allUnchanged(store, mRemotePath, p, cloudName = mCloudEntity.name)
    }

    override suspend fun resolveMainBackupDir(existingMain: PackageEntity): String? {
        val srcNew = "${mRemoteAppsDir}/${existingMain.archivesRelativeDir}"
        val srcLegacy = "${mRemoteAppsDir}/${existingMain.legacyArchivesRelativeDir}"
        return if (remoteExists(srcNew)) srcNew
        else if (remoteExists(srcLegacy)) srcLegacy
        else null
    }

    override suspend fun resolveCurrentRemoteMainDir(p: PackageEntity): String? {
        val dir = getRemoteAppDir(resolveArchiveRelativeDir(p))
        return dir.takeIf { remoteExists(it) }
    }

    override suspend fun computeRemoteUnchangedTypes(
        p: PackageEntity,
        decisions: Map<DataType, IncrementalBackupUtil.SourceState>,
        mainDir: String,
    ): Set<DataType> = mPackagesBackupUtil.computeRemoteUnchanged(
        p = p,
        decisions = decisions,
        client = mClient,
        mainDir = mainDir,
    )

    override suspend fun buildIncrementalContext(
        decisions: Map<DataType, IncrementalBackupUtil.SourceState>,
        refDir: String?,
        remoteUnchanged: Set<DataType>,
    ): IncrementalContext = IncrementalContext(
        enabled = true,
        refDir = refDir,
        decisions = decisions,
        remoteClient = mClient,
        remoteRefDir = refDir,
        remoteUnchanged = remoteUnchanged,
    )

    private data class PackageBackupBatch(
        val expectedHead: FileSnapshotChainUtil.SnapshotHead?,
        val pendingUpdates: MutableList<com.xayah.core.util.PendingHeadUpdate> = mutableListOf(),
        val stagedCheckpointSlots: MutableList<String> = mutableListOf(),
        val tracker: com.xayah.core.util.PackageCrossTypeTracker,
    )

    private var currentBackupBatch: PackageBackupBatch? = null

    override suspend fun onPackageBackupStart(p: PackageEntity) {
        val store = mClient as? SnapshotRemoteStore
        val expectedHead = store?.let {
            val root = FileSnapshotChainUtil.packagesRoot(mRemotePath, p.packageName, p.userId)
            SnapshotCommitCoordinator(it, root).readHead()
        }
        currentBackupBatch = PackageBackupBatch(
            expectedHead = expectedHead,
            tracker = com.xayah.core.util.PackageCrossTypeTracker("backup", p.packageName, p.userId),
        )
    }

    override fun shouldAbortRemainingBackupTypes(t: TaskDetailPackageEntity): Boolean {
        return currentBackupBatch?.tracker?.hasFailure == true
    }

    override suspend fun onPackageBackupCommit(p: PackageEntity, t: TaskDetailPackageEntity): Boolean {
        val batch = currentBackupBatch ?: return true
        val store = mClient as? SnapshotRemoteStore ?: return true
        if (batch.pendingUpdates.isEmpty()) {
            batch.tracker.markStagedAsCommitted()
            return true
        }
        return try {
            val root = FileSnapshotChainUtil.packagesRoot(mRemotePath, p.packageName, p.userId)
            SnapshotCommitCoordinator(store, root).publishBatchHead(batch.expectedHead, batch.pendingUpdates) { progress ->
                log { "Batch head publish package=${p.packageName} user=${p.userId}: $progress" }
            }
            batch.tracker.markStagedAsCommitted()
            // 仅在批次 head 原子发布成功后清理本次暂留的 R2 本地断点与分卷目录
            runCatching { snapshots.cleanCheckpoints(batch.stagedCheckpointSlots) }.onFailure { err ->
                log { "Failed to clean committed R2 checkpoints: ${err.message}" }
            }
            batch.stagedCheckpointSlots.clear()
            true
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (failure: Throwable) {
            batch.tracker.markStagedAsUncommitted()
            val summary = "${batch.tracker.formatSummary()}\nBatch head publish failed: ${failure.message}\n${failure.stackTraceToString()}"
            log { summary }
            t.update(dataType = DataType.PACKAGE_USER, state = OperationState.ERROR, log = "${t.userInfo.log}\n$summary".trim())
            false
        }
    }

    override suspend fun onPackageBackupEnd(p: PackageEntity, t: TaskDetailPackageEntity) {
        val batch = currentBackupBatch ?: return
        currentBackupBatch = null
        if (!t.isSuccess) {
            batch.tracker.markStagedAsUncommitted()
            val summary = batch.tracker.formatSummary()
            log { summary }
            t.update(dataType = DataType.PACKAGE_USER, log = "${t.userInfo.log}\n$summary".trim())
        }
    }

    override suspend fun backup(type: DataType, p: PackageEntity, r: PackageEntity?, t: TaskDetailPackageEntity, dstDir: String, ctx: IncrementalContext) {
        val batch = currentBackupBatch
        val store = mClient as? SnapshotRemoteStore
        if (store != null && type != DataType.PACKAGE_APK) {
            val pending = snapshots.backup(
                store = store,
                remote = mRemotePath,
                p = p,
                type = type,
                task = t,
                deferHeadPublish = batch != null,
                cloudName = mCloudEntity.name,
                onCheckpointStaged = { slotKey -> batch?.stagedCheckpointSlots?.add(slotKey) },
                protectedSlotKeys = batch?.stagedCheckpointSlots?.toSet().orEmpty(),
            )
            val state = t.get(type).state
            if (state == OperationState.DONE) {
                mHasAnyPackageMutation = true
            }
            when {
                state == OperationState.ERROR -> batch?.tracker?.record(type.type, com.xayah.core.util.TypeCommitState.FAILED, t.get(type).log)
                state == OperationState.SKIP -> batch?.tracker?.record(type.type, com.xayah.core.util.TypeCommitState.SKIPPED)
                pending != null -> {
                    batch?.pendingUpdates?.add(pending)
                    batch?.tracker?.record(type.type, com.xayah.core.util.TypeCommitState.STAGED)
                }
                else -> batch?.tracker?.record(type.type, com.xayah.core.util.TypeCommitState.COMMITTED)
            }
            t.update(dataType = type, progress = 1f)
            t.update(processingIndex = t.processingIndex + 1)
            return
        }
        val remoteAppDir = getRemoteAppDir(resolveArchiveRelativeDir(p))
        if (type in ctx.remoteUnchanged) {
            val remoteRefDir = ctx.remoteRefDir
            if (remoteRefDir == null) {
                // 远端主目录中的归档与当前源一致，原地保留即可。
                t.update(dataType = type, state = OperationState.SKIP, progress = 1f)
                t.update(processingIndex = t.processingIndex + 1)
                return
            }
            val srcArchive = mPackagesBackupUtil.archiveDstIn(remoteRefDir, type, p)
            if (mCloudRepo.migrateRemoteArchive(client = mClient, srcArchive = srcArchive, dstDir = remoteAppDir)) {
                t.update(dataType = type, state = OperationState.SKIP, progress = 1f)
                t.update(processingIndex = t.processingIndex + 1)
                return
            }
            log { "Failed to migrate unchanged archive for $type, fallback to full backup." }
        }
        // 迁移失败的类型必须从 remoteUnchanged 移除，否则 backupApk/backupData 会再次直接 SKIP。
        val effectiveCtx = if (type in ctx.remoteUnchanged) {
            ctx.copy(remoteUnchanged = ctx.remoteUnchanged - type)
        } else {
            ctx
        }
        val result = if (type == DataType.PACKAGE_APK) {
            mPackagesBackupUtil.backupApk(p = p, t = t, r = r, dstDir = dstDir, ctx = effectiveCtx)
        } else {
            mPackagesBackupUtil.backupData(p = p, t = t, r = r, dataType = type, dstDir = dstDir, ctx = effectiveCtx)
        }
        if (result.isSuccess && t.get(type).state != OperationState.SKIP) {
            mPackagesBackupUtil.upload(client = mClient, p = p, t = t, dataType = type, srcDir = dstDir, dstDir = remoteAppDir)
        }
        if (t.get(type).state == OperationState.DONE) {
            mHasAnyPackageMutation = true
        }
        when (t.get(type).state) {
            OperationState.ERROR -> batch?.tracker?.record(type.type, com.xayah.core.util.TypeCommitState.FAILED, t.get(type).log)
            OperationState.SKIP -> batch?.tracker?.record(type.type, com.xayah.core.util.TypeCommitState.SKIPPED)
            else -> batch?.tracker?.record(type.type, com.xayah.core.util.TypeCommitState.COMMITTED)
        }
        t.update(dataType = type, progress = 1f)
        t.update(processingIndex = t.processingIndex + 1)
    }

    override suspend fun onConfigSaved(path: String, archivesRelativeDir: String, p: PackageEntity): Boolean {
        val dir = getRemoteAppDir(archivesRelativeDir)
        val store = mClient as? SnapshotRemoteStore
        if (store != null) {
            // The version pointer follows the config when the user preserves a backup.
            // Older preserved directories without it must never follow the current head.
            val root = FileSnapshotChainUtil.packagesRoot(mRemotePath, p.packageName, p.userId)
            SnapshotCommitCoordinator(store, root).readHead()?.let { head ->
                val pointer = "$dir/${FileSnapshotChainUtil.HEAD_FILE_NAME}"
                val existing = store.readTextStrict(pointer)
                val serialized = FileSnapshotChainUtil.serializeHead(head)
                store.replaceTextIfMatchStrict(pointer, existing, serialized)
                check(FileSnapshotChainUtil.parseHead(store.readTextStrict(pointer)) == head)
                com.xayah.core.util.PackageMaintenanceCatalog.registerVersionDir(
                    store = store,
                    remote = mRemotePath,
                    packageName = p.packageName,
                    userId = p.userId,
                    versionDir = dir,
                )
            }
        }
        return mCloudRepo.upload(client = mClient, src = path, dstDir = dir).isSuccess
    }

    private val mAuxUploadTracker by lazy {
        PostProcessingUploadTracker(PostProcessingUploadTracker.defaultStateFile(mContext.filesDir))
    }

    private fun probeRemoteFileSizeForAux(remoteDir: String, fileName: String): Long? {
        val store = mClient as? SnapshotRemoteStore
        if (store != null) {
            val entries = runCatching { store.listEntriesStrict(remoteDir) }.getOrNull() ?: return null
            return entries.firstOrNull { !it.isDirectory && it.name == fileName }?.size
        }
        val remoteFile = "${remoteDir.trimEnd('/')}/$fileName"
        return runCatching {
            if (mClient.exists(remoteFile)) mClient.size(remoteFile) else null
        }.getOrNull()
    }

    private suspend fun uploadAuxWithM4(
        path: String,
        dstDir: String,
        entity: ProcessingInfoEntity,
        markSkippedOnEntity: Boolean,
    ) {
        val file = File(path)
        // 兼容 KernelSU 等 root shell 产出的 icon.tar / configurations.json（可能为 root:root 0600），
        // 在应用进程计算 SHA-256 前先收敛到应用属主与 SELinux 上下文，避免 EACCES。
        if (file.isFile) {
            val fileCanon = runCatching { file.canonicalPath }.getOrDefault(file.absolutePath)
            val cacheCanon = runCatching { mContext.cacheDir.canonicalPath }.getOrDefault(mContext.cacheDir.absolutePath)
            val filesCanon = runCatching { mContext.filesDir.canonicalPath }.getOrDefault(mContext.filesDir.absolutePath)
            val refDir = when {
                fileCanon.startsWith("$cacheCanon/") -> mContext.cacheDir
                fileCanon.startsWith("$filesCanon/") -> mContext.filesDir
                else -> null
            }
            if (refDir != null) {
                runCatching {
                    com.xayah.core.util.command.SELinux.adoptAppPrivateFiles(
                        referenceDir = refDir,
                        files = listOf(file),
                    )
                }
            }
        }
        val decision = mAuxUploadTracker.evaluate(
            localFile = file,
            cloudName = mCloudEntity.name,
            remotePath = mRemotePath,
            remoteDir = dstDir,
            taskSuccessCount = mTaskEntity.successCount,
            taskFailureCount = mTaskEntity.failureCount,
            taskHadAnyMutation = mHasAnyPackageMutation,
            remoteSizeProbe = { probeRemoteFileSizeForAux(dstDir, file.name) },
        )
        if (!decision.shouldUpload) {
            log { decision.reason }
            if (markSkippedOnEntity) {
                entity.update(state = OperationState.SKIP, progress = 1f, log = decision.reason, content = "")
            }
            return
        }
        entity.update(state = OperationState.UPLOADING)
        var flag = true
        var progress = 0f
        with(CoroutineScope(coroutineContext)) {
            launch {
                while (flag) {
                    entity.update(content = "${(progress * 100).toInt()}%")
                    delay(500)
                }
            }
        }
        mCloudRepo.upload(client = mClient, src = path, dstDir = dstDir, onUploading = { read, total -> progress = read.toFloat() / total }).apply {
            if (isSuccess && decision.sha256 != null && decision.size > 0L) {
                runCatching {
                    mAuxUploadTracker.recordUploaded(
                        cloudName = mCloudEntity.name,
                        remotePath = mRemotePath,
                        remoteDir = dstDir,
                        fileName = file.name,
                        sha256 = decision.sha256!!,
                        size = decision.size,
                    )
                }
            }
            entity.update(state = if (isSuccess) OperationState.DONE else OperationState.ERROR, log = if (isSuccess) null else outString, content = "100%")
        }
        flag = false
    }

    override suspend fun onItselfSaved(path: String, entity: ProcessingInfoEntity) {
        uploadAuxWithM4(path = path, dstDir = mRemotePath, entity = entity, markSkippedOnEntity = true)
    }

    override suspend fun onIconsSaved(path: String, entity: ProcessingInfoEntity) {
        uploadAuxWithM4(path = path, dstDir = mRemoteConfigsDir, entity = entity, markSkippedOnEntity = true)
    }

    override suspend fun onConfigsSaved(path: String, entity: ProcessingInfoEntity) {
        uploadAuxWithM4(path = path, dstDir = mRemoteConfigsDir, entity = entity, markSkippedOnEntity = false)
    }

    override suspend fun clear() {
        mRootService.deleteRecursively(mRootDir)
        if (::mClient.isInitialized) mClient.disconnect()
    }

    // 修复：保留历史备份在云场景失效。归档旧主备份需在远程执行 rename，否则旧备份被新备份上传覆盖。
    // 返回归档后的远端目录：未变化类型据此从保护版本迁移回新主目录；失败返回 null，由调用方回退全量。
    override suspend fun archiveMainBackup(existingMain: PackageEntity): String? {
        // 定位现存主备份的真实路径：先按新（应用名_包名）找，再回退旧（纯包名），
        // 这样无论「云端目录仅用包名」开关处于哪种状态都能命中现有目录。
        val srcNew = "${mRemoteAppsDir}/${existingMain.archivesRelativeDir}"
        val srcLegacy = "${mRemoteAppsDir}/${existingMain.legacyArchivesRelativeDir}"
        val isLegacy = !remoteExists(srcNew) && remoteExists(srcLegacy)
        val src = if (isLegacy) srcLegacy else srcNew
        if (!remoteExists(src)) return null

        // 归档必须落在**源目录自身的父目录**下（即 src 后追加 @preserveId）。
        // 若按 archivesRelativeDir 算目标，开关在两次备份间翻转时会变成跨父目录 rename，
        // FTP 等不支持自动建父目录的服务会抛 IOException 并崩溃（用户实测复现）。
        val srcRel = if (isLegacy) existingMain.legacyArchivesRelativeDir else existingMain.archivesRelativeDir
        var preserveId = DateUtil.getPreserveTimestamp()
        var archived = existingMain.copy(indexInfo = existingMain.indexInfo.copy(preserveId = preserveId))
        var dst = "${mRemoteAppsDir}/${preserveArchiveRelativeDir(srcRel, preserveId)}"
        while (remoteExists(dst)) {
            preserveId = DateUtil.nextPreserveTimestamp(preserveId)
            archived = existingMain.copy(indexInfo = existingMain.indexInfo.copy(preserveId = preserveId))
            dst = "${mRemoteAppsDir}/${preserveArchiveRelativeDir(srcRel, preserveId)}"
        }

        // 使用本任务独占的临时目录：绝不复用/删除整个云端暂存目录，避免并发或失败时误删其他暂存文件。
        val tmpDir = File(
            mContext.cacheDir,
            "preserve_${System.currentTimeMillis()}_${UUID.randomUUID()}",
        )
        try {
            if (tmpDir.mkdirs().not()) {
                log { "Failed to create preserve temp dir: ${tmpDir.path}" }
                return null
            }
            val tmpJsonPath = PathUtil.getPackageRestoreConfigDst(tmpDir.path)
            val writeResult = mRootService.writeJson(data = archived, dst = tmpJsonPath)
            if (writeResult.isSuccess.not()) {
                log { "Failed to write archived config for $src: ${writeResult.outString}" }
                return null
            }
            val uploadResult = mCloudRepo.upload(client = mClient, src = tmpJsonPath, dstDir = src)
            if (uploadResult.isSuccess.not()) {
                log { "Failed to upload archived config to $src: ${uploadResult.outString.take(300)}" }
                return null
            }

            var renamed = false
            try {
                mClient.renameTo(src, dst)
                renamed = true
            } catch (e: CancellationException) {
                throw e
            } catch (e: Throwable) {
                log { "Failed to rename archived cloud backup: $src -> $dst: ${e.message}" }
            }
            if (renamed.not()) {
                // rename 失败：src 仍在原位，但 config 已被改成 archived；尽量写回原记录，
                // 避免主目录被扫描成 preserveId 非 0 的幽灵历史版本。
                try {
                    val restoreWrite = mRootService.writeJson(data = existingMain, dst = tmpJsonPath)
                    if (restoreWrite.isSuccess) {
                        val restoreUpload = mCloudRepo.upload(client = mClient, src = tmpJsonPath, dstDir = src)
                        if (restoreUpload.isSuccess.not()) {
                            log { "Failed to restore config for $src: ${restoreUpload.outString.take(300)}" }
                        }
                    } else {
                        log { "Failed to write original config for $src: ${restoreWrite.outString}" }
                    }
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Throwable) {
                    log { "Failed to restore config for $src: ${e.message}" }
                }
                return null
            }
            mPackageDao.upsert(archived)
            return dst
        } catch (e: CancellationException) {
            throw e
        } catch (e: Throwable) {
            log { "Failed to archive main cloud backup $src: ${e.message}" }
            return null
        } finally {
            tmpDir.deleteRecursively()
        }
    }

    // 修复：清理超量旧归档需在远程执行删除，否则远程旧版本不会被真正删除
    override suspend fun deleteArchiveDir(old: PackageEntity) {
        val dirNew = "${mRemoteAppsDir}/${old.archivesRelativeDir}"
        // 同 medium 侧：afterPostProcessing() 在 clear() 之后执行，mClient 已 disconnect，
        // FTP 的 exists() 断连时静默返回 false 会让远端旧目录变成幽灵。重建短连接再删。
        var removed = false
        mCloudRepo.withClient(name = mCloudEntity.name) { client, _ ->
            val dir = if (runCatching { client.exists(dirNew) }.getOrDefault(false)) dirNew
            else "${mRemoteAppsDir}/${old.legacyArchivesRelativeDir}"
            if (runCatching { client.exists(dir) }.getOrDefault(false)) client.deleteRecursively(dir)
            // 删除后的复查无法确认时按「仍存在」处理，保留 DB 记录，避免产生幽灵版本。
            removed = runCatching { client.exists(dir) }.getOrDefault(true).not()
        }
        if (removed) {
            mPackageDao.delete(old.id)
        } else {
            log { "Failed to delete preserved cloud backup, keeping DB record: $dirNew" }
        }
    }

    @Inject
    override lateinit var mPackageDao: PackageDao

    @Inject
    override lateinit var mPackageRepo: PackageRepository

    @Inject
    override lateinit var mPackagesBackupUtil: PackagesBackupUtil

    override val mRootDir by lazy { mPathUtil.getCloudTmpDir() }
    override val mAppsDir by lazy { mPathUtil.getCloudTmpAppsDir() }
    override val mConfigsDir by lazy { mPathUtil.getCloudTmpConfigsDir() }

    @Inject
    lateinit var mCloudRepo: CloudRepository

    private lateinit var mCloudEntity: CloudEntity
    private lateinit var mClient: CloudClient
    private lateinit var mRemotePath: String
    private lateinit var mRemoteAppsDir: String
    private lateinit var mRemoteConfigsDir: String
    private var mPkgOnlyDir = false
    private var mHasAnyPackageMutation = false
    private var maintenanceLease: AutoCloseable? = null
    private var maintenanceInitializationFailure: String? = null
    private val maintenanceStateLock = Any()
    private var maintenanceActiveCalls = 0
    private var maintenanceDestroyRequested = false
}
