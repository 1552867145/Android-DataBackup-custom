package com.xayah.core.service.packages.restore

import com.xayah.core.data.repository.CloudRepository
import com.xayah.core.data.repository.PackageRepository
import com.xayah.core.data.repository.TaskRepository
import com.xayah.core.database.dao.PackageDao
import com.xayah.core.database.dao.TaskDao
import com.xayah.core.datastore.readCloudPkgOnlyDir
import com.xayah.core.model.DataType
import com.xayah.core.model.OpType
import com.xayah.core.model.TaskType
import com.xayah.core.model.database.CloudEntity
import com.xayah.core.model.database.PackageEntity
import com.xayah.core.model.database.TaskDetailPackageEntity
import com.xayah.core.model.database.TaskEntity
import com.xayah.core.network.client.CloudClient
import com.xayah.core.util.SnapshotRemoteStore
import com.xayah.core.service.util.PackagesSnapshotRestoreUtil
import com.xayah.core.rootservice.service.RemoteRootService
import com.xayah.core.service.util.CommonBackupUtil
import com.xayah.core.service.util.PackagesRestoreUtil
import com.xayah.core.util.PathUtil
import com.xayah.core.util.PackageGcRestoreGuard
import com.xayah.core.util.PackageMaintenanceGate
import dagger.hilt.android.AndroidEntryPoint
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.CancellationException
import javax.inject.Inject

@AndroidEntryPoint
internal class RestoreServiceCloudImpl @Inject constructor() : AbstractRestoreService() {
    override val mTAG: String = "RestoreServiceCloudImpl"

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
            opType = OpType.RESTORE,
            taskType = TaskType.PACKAGE,
            startTimestamp = mStartTimestamp,
            endTimestamp = mEndTimestamp,
            backupDir = mRootDir,
            isProcessing = true,
        )
    }

    override suspend fun getPackages(): List<PackageEntity> {
        try {
            mCloudRepo.getClient().also { (c, e) ->
                mCloudEntity = e
                mClient = c
            }
            (mClient as? SnapshotRemoteStore)?.let { store ->
                val lease = PackageMaintenanceGate.acquire(mContext.cacheDir, "Snapshot packages restore task ${mTaskEntity.id}")
                try {
                    synchronized(restoreStateLock) {
                        check(!restoreDestroyRequested && restoreLease == null) { "云端恢复已停止，拒绝重新启动" }
                        restoreLease = lease
                    }
                } catch (error: Throwable) {
                    lease.close()
                    throw error
                }
                gcRestore = PackageGcRestoreGuard(store.maintenanceReader(mCloudEntity.remote), mCloudEntity.remote)
            }

            mRemotePath = mCloudEntity.remote
            mPkgOnlyDir = mContext.readCloudPkgOnlyDir().first()
            mRemoteAppsDir = mPathUtil.getCloudRemoteAppsDir(mRemotePath)
            mRemoteConfigsDir = mPathUtil.getCloudRemoteConfigsDir(mRemotePath)
            mTaskEntity.update(cloud = mCloudEntity.name, backupDir = mRemotePath)

            return mPackageRepo.queryActivated(OpType.RESTORE, mCloudEntity.name, mCloudEntity.remote)
        } catch (error: Throwable) {
            releaseRestoreLease()
            if (::mClient.isInitialized) runCatching { mClient.disconnect() }
            throw error
        }
    }

    // 「云端目录名不含中文」开关：与备份侧 BackupServiceCloudImpl 同一数据源（getPackages 时读取），
    // 开启后按 legacyArchivesRelativeDir（纯包名）拼远端目录，与上传目录名保持一致。
    private fun getRemoteAppDir(p: PackageEntity) = "${mRemoteAppsDir}/${if (mPkgOnlyDir) p.legacyArchivesRelativeDir else p.archivesRelativeDir}"

    @Inject
    lateinit var snapshots: PackagesSnapshotRestoreUtil

    private data class PackageRestoreBatch(
        val tracker: com.xayah.core.util.PackageCrossTypeTracker,
        var pinnedHeadLoaded: Boolean = false,
        var pinnedHead: com.xayah.core.util.FileSnapshotChainUtil.SnapshotHead? = null,
    )

    private var currentRestoreBatch: PackageRestoreBatch? = null

    override suspend fun onPackageRestoreStart(p: PackageEntity, t: TaskDetailPackageEntity) {
        currentRestoreBatch = PackageRestoreBatch(
            tracker = com.xayah.core.util.PackageCrossTypeTracker("restore", p.packageName, p.userId),
        )
    }

    override fun shouldAbortRemainingRestoreTypes(t: TaskDetailPackageEntity): Boolean {
        return currentRestoreBatch?.tracker?.hasFailure == true
    }

    override suspend fun onPackageRestoreEnd(p: PackageEntity, t: TaskDetailPackageEntity) {
        val batch = currentRestoreBatch ?: return
        currentRestoreBatch = null
        if (!t.isSuccess && batch.tracker.hasFailure) {
            val summary = batch.tracker.formatSummary()
            log { summary }
            t.update(dataType = DataType.PACKAGE_USER, log = "${t.userInfo.log}\n$summary".trim())
        }
    }

    private fun recordRestoreOutcome(type: DataType, t: TaskDetailPackageEntity) {
        val batch = currentRestoreBatch ?: return
        val info = when (type) {
            DataType.PACKAGE_APK -> t.apkInfo
            DataType.PACKAGE_USER -> t.userInfo
            DataType.PACKAGE_USER_DE -> t.userDeInfo
            DataType.PACKAGE_DATA -> t.dataInfo
            DataType.PACKAGE_OBB -> t.obbInfo
            DataType.PACKAGE_MEDIA -> t.mediaInfo
            else -> return
        }
        when (info.state) {
            com.xayah.core.model.OperationState.ERROR -> batch.tracker.record(type.type, com.xayah.core.util.TypeCommitState.FAILED, info.log)
            com.xayah.core.model.OperationState.SKIP -> batch.tracker.record(type.type, com.xayah.core.util.TypeCommitState.SKIPPED)
            else -> batch.tracker.record(type.type, com.xayah.core.util.TypeCommitState.COMMITTED)
        }
    }

    override suspend fun restore(type: DataType, userId: Int, p: PackageEntity, t: TaskDetailPackageEntity, srcDir: String) {
        val phase = try { beginRestorePhase() } catch (error: Exception) {
            t.update(type, state = com.xayah.core.model.OperationState.ERROR, progress = 1f, log = error.message)
            recordRestoreOutcome(type, t)
            t.update(processingIndex = t.processingIndex + 1)
            return
        }
        try {
            val preferred = getRemoteAppDir(p)
            val store = mClient as? SnapshotRemoteStore
            val remoteAppDir = try {
                if (store != null && !store.existsStrict(preferred)) {
                    val alternate = if (mPkgOnlyDir) p.archivesRelativeDir else p.legacyArchivesRelativeDir
                    val altPath = "$mRemoteAppsDir/$alternate"
                    if (store.existsStrict(altPath)) altPath
                    else throw java.io.IOException("Selected restore directory does not exist: $preferred")
                } else preferred
            } catch (e: java.io.IOException) {
                t.update(type, state = com.xayah.core.model.OperationState.ERROR, progress = 1f, log = e.message)
                recordRestoreOutcome(type, t)
                t.update(processingIndex = t.processingIndex + 1)
                return
            }
            try {
                // Recheck stale UI selections before APK/archive GET or any snapshot staging.
                gcRestore?.requireActiveVersion(p.packageName, p.userId, remoteAppDir)
            } catch (error: CancellationException) {
                throw error
            } catch (error: Exception) {
                t.update(type, state = com.xayah.core.model.OperationState.ERROR, progress = 1f, log = error.message)
                recordRestoreOutcome(type, t)
                t.update(processingIndex = t.processingIndex + 1)
                return
            }
            if (store != null && type != DataType.PACKAGE_APK) {
                val batch = currentRestoreBatch
                val pinnedHead = if (batch != null) {
                    if (!batch.pinnedHeadLoaded) {
                        batch.pinnedHead = try {
                            snapshots.resolveRestoreHead(store, mRemotePath, remoteAppDir, p)
                        } catch (error: CancellationException) {
                            throw error
                        } catch (error: Exception) {
                            t.update(type, state = com.xayah.core.model.OperationState.ERROR, progress = 1f, log = error.message)
                            recordRestoreOutcome(type, t)
                            t.update(processingIndex = t.processingIndex + 1)
                            return
                        }
                        batch.pinnedHeadLoaded = true
                    }
                    batch.pinnedHead
                } else null
                if (snapshots.tryRestore(
                        store, mRemotePath, remoteAppDir, userId, p, type, t,
                        pinnedHead = pinnedHead, hasPinnedHead = batch != null,
                    )
                ) {
                    recordRestoreOutcome(type, t)
                    t.update(dataType = type, progress = 1f)
                    t.update(processingIndex = t.processingIndex + 1)
                    return
                }
            }
            mPackagesRestoreUtil.download(client = mClient, p = p, t = t, dataType = type, srcDir = remoteAppDir, dstDir = srcDir, cacheNamespace = "${mCloudEntity.name}|$remoteAppDir") { mP, mT, _, mPath ->
                if (type == DataType.PACKAGE_APK) {
                    mPackagesRestoreUtil.restoreApk(userId = userId, p = mP, t = mT, srcDir = mPath)
                } else {
                    mPackagesRestoreUtil.restoreData(userId = userId, p = mP, t = mT, dataType = type, srcDir = mPath)
                }
            }

            recordRestoreOutcome(type, t)
            t.update(dataType = type, progress = 1f)
            t.update(processingIndex = t.processingIndex + 1)
        } finally { if (phase) endRestorePhase() }
    }

    @Inject
    override lateinit var mPackageDao: PackageDao

    @Inject
    override lateinit var mPackageRepo: PackageRepository

    @Inject
    override lateinit var mPackagesRestoreUtil: PackagesRestoreUtil

    override val mRootDir by lazy { mPathUtil.getCloudTmpDir() }
    override val mAppsDir by lazy { mPathUtil.getCloudTmpAppsDir() }
    override val mConfigsDir by lazy { mPathUtil.getCloudTmpConfigsDir() }

    // 云端恢复完成后清理下载的临时文件（与备份侧对齐）。
    // 此前未实现 clear()，下载的归档会永久残留在 DataBackupTmpDir 占用空间。
    override suspend fun clear() {
        try { mRootService.deleteRecursively(mRootDir) }
        finally {
            try { if (::mClient.isInitialized) mClient.disconnect() }
            finally { releaseRestoreLease() }
        }
    }

    // stopSelf does not cancel an in-flight caller: keep its gate until archive/staging work exits.
    override fun onDestroy() {
        try {
            synchronized(restoreStateLock) { restoreDestroyRequested = true }
            releaseRestoreLease()
        } finally { super.onDestroy() }
    }

    private fun beginRestorePhase(): Boolean {
        if (mClient !is SnapshotRemoteStore) return false
        synchronized(restoreStateLock) {
            check(!restoreDestroyRequested && !restoreReleaseRequested && restoreLease != null) {
                "云端恢复操作已停止，拒绝读取或安装备份对象"
            }
            restoreActiveCalls++
        }
        return true
    }

    private fun endRestorePhase() {
        val lease = synchronized(restoreStateLock) {
            check(restoreActiveCalls > 0)
            restoreActiveCalls--
            if (restoreActiveCalls == 0 && restoreReleaseRequested) restoreLease.also { restoreLease = null } else null
        }
        lease?.close()
    }

    private fun releaseRestoreLease() {
        val lease = synchronized(restoreStateLock) {
            restoreReleaseRequested = true
            if (restoreActiveCalls == 0) restoreLease.also { restoreLease = null } else null
        }
        lease?.close()
    }

    @Inject
    lateinit var mCloudRepo: CloudRepository

    private var mPkgOnlyDir = false
    private var gcRestore: PackageGcRestoreGuard? = null
    private val restoreStateLock = Any()
    private var restoreLease: AutoCloseable? = null
    private var restoreActiveCalls = 0
    private var restoreDestroyRequested = false
    private var restoreReleaseRequested = false

    private lateinit var mCloudEntity: CloudEntity
    private lateinit var mClient: CloudClient
    private lateinit var mRemotePath: String
    private lateinit var mRemoteAppsDir: String
    private lateinit var mRemoteConfigsDir: String
}
