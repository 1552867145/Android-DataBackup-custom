package com.xayah.core.rootservice.service

import android.content.ComponentName
import android.content.Context
import android.content.Intent
import android.content.ServiceConnection
import android.content.pm.PackageInfo
import android.content.pm.UserInfo
import android.os.Binder
import android.os.IBinder
import android.os.Parcel
import android.os.ParcelFileDescriptor
import android.os.Process
import android.os.RemoteException
import android.os.UserHandle
import com.google.gson.reflect.TypeToken
import com.google.gson.Gson
import com.topjohnwu.superuser.ipc.RootService
import com.xayah.core.datastore.ConstantUtil.DEFAULT_TIMEOUT
import com.xayah.core.model.database.PackagePermission
import com.xayah.core.rootservice.IRemoteRootService
import com.xayah.core.rootservice.impl.RemoteRootServiceImpl
import com.xayah.core.rootservice.parcelables.PathParcelable
import com.xayah.core.rootservice.parcelables.SnapshotEntryParcelable
import com.xayah.core.rootservice.parcelables.StatFsParcelable
import com.xayah.core.rootservice.parcelables.StorageStatsParcelable
import com.xayah.core.rootservice.util.ExceptionUtil.tryOnScope
import com.xayah.core.rootservice.util.withMainContext
import com.xayah.core.util.FileSnapshotChainUtil
import com.xayah.core.util.PackageBackupQuiescenceReport
import com.xayah.core.util.SnapshotTar
import com.xayah.core.util.SnapshotHashIndex
import com.xayah.core.util.SnapshotScanDiskList
import com.xayah.core.util.SnapshotScanDiagnostics
import com.xayah.core.util.GsonUtil
import com.xayah.core.util.LogUtil
import com.xayah.core.util.PathUtil
import com.xayah.core.util.model.ShellResult
import com.xayah.core.util.withLog
import kotlinx.coroutines.CancellableContinuation
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.decodeFromByteArray
import kotlinx.serialization.encodeToByteArray
import kotlinx.serialization.protobuf.ProtoBuf
import java.io.File
import java.io.Closeable
import java.util.IdentityHashMap
import java.util.concurrent.ConcurrentHashMap
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException

data class StrictFileTreeScanResult(
    val ok: Boolean,
    val entries: List<SnapshotEntryParcelable>,
    val error: String? = null,
    val hashedBytes: Long = 0,
    val reusedFiles: Int = 0,
    val skippedSpecialFiles: Int = 0,
    val skippedSpecialExamples: List<String> = emptyList(),
    val snapshotEntries: List<FileSnapshotChainUtil.SnapshotEntry>? = null,
) : Closeable {
    override fun close() { (snapshotEntries as? Closeable)?.close() }
}

internal fun <T> resumeIfActive(continuation: CancellableContinuation<T>, value: T): Boolean {
    if (!continuation.isActive) return false
    continuation.resume(value)
    return true
}

internal fun <T> resumeWithExceptionIfActive(continuation: CancellableContinuation<T>, exception: Throwable): Boolean {
    if (!continuation.isActive) return false
    continuation.resumeWithException(exception)
    return true
}

class RemoteRootService(private val context: Context) {
    private var mService: IRemoteRootService? = null
    private var mConnection: ServiceConnection? = null
    private var mutex = Mutex()
    private var retries = 0
    private val intent by lazy {
        Intent().apply {
            component = ComponentName(context.packageName, RemoteRootService::class.java.name)
        }
    }
    val gsonUtil by lazy { GsonUtil() }
    private data class ClientQuiescence(
        val owner: IBinder, val service: IRemoteRootService, val report: PackageBackupQuiescenceReport,
    )
    private val quiescenceSessions = ConcurrentHashMap<String, ClientQuiescence>()
    private val openSnapshotScans = IdentityHashMap<SnapshotScanDiskList, Boolean>()
    @Volatile private var lastScanDiagnostics: SnapshotScanDiagnostics? = null

    /** Package/preflight owners release the disk result after their final plan/manifest use. */
    fun releaseSnapshotScan(entries: List<FileSnapshotChainUtil.SnapshotEntry>?) {
        val disk = entries as? SnapshotScanDiskList ?: return
        synchronized(openSnapshotScans) { openSnapshotScans.remove(disk) }
        disk.close()
    }

    fun closeSnapshotScans() {
        val scans = synchronized(openSnapshotScans) {
            openSnapshotScans.keys.toList().also { openSnapshotScans.clear() }
        }
        scans.forEach { runCatching { it.close() }.onFailure { error -> log { "Snapshot scan cache close failed: ${error.stackTraceToString()}" } } }
    }

    private fun scanStatus(): String = lastScanDiagnostics?.let { " lastSnapshotScan=${Gson().toJson(it)}" }.orEmpty()

    private fun <T> readJsonResult(pfd: ParcelFileDescriptor, type: Class<T>): T =
        ParcelFileDescriptor.AutoCloseInputStream(pfd).bufferedReader(Charsets.UTF_8).use {
            Gson().fromJson(it, type)
        }

    // TODO: Will this cause memory leak? It needs to test.
    var onFailure: (Throwable) -> Unit = {}

    private fun log(msg: () -> String) = LogUtil.log { "RemoteRootService" to msg() }

    companion object {
        // bind 回调（onServiceConnected）偶发永不返回（概率性，两台设备长期复现）。
        // suspendCoroutine 无超时会永久挂起，且占用 getService 的全局 mutex，
        // 导致整个 app 的 root 功能瘫痪。必须加超时兜底。
        private const val BIND_TIMEOUT_MS = 10_000L
    }

    class RemoteRootService : RootService() {
        init {
            if (Process.myUid() == 0)
                System.loadLibrary("nativelib")
        }

        override fun onBind(intent: Intent): IBinder = RemoteRootServiceImpl(applicationContext)
    }

    private suspend fun bindService(): IRemoteRootService = try {
        withTimeout(BIND_TIMEOUT_MS) {
            delay(1000)
            // 必须用 suspendCancellableCoroutine：suspendCoroutine 不可取消，
            // withTimeout 的超时信号无法中断它，超时会完全不生效
            suspendCancellableCoroutine { continuation ->
                if (mService == null) {
                    retries++
                    destroyService()
                    log { "Trying to bind the service..." }
                    mConnection = object : ServiceConnection {
                        override fun onServiceConnected(name: ComponentName, service: IBinder) {
                            mService = IRemoteRootService.Stub.asInterface(service)
                            resumeIfActive(continuation, mService!!)
                        }

                        override fun onServiceDisconnected(name: ComponentName) {
                            mService = null
                            mConnection = null
                            val msg = "Service disconnected.${scanStatus()}"
                            log { msg }
                            resumeWithExceptionIfActive(continuation, RemoteException(msg))
                        }

                        override fun onBindingDied(name: ComponentName) {
                            mService = null
                            mConnection = null
                            val msg = "Binding died.${scanStatus()}"
                            log { msg }
                            resumeWithExceptionIfActive(continuation, RemoteException(msg))
                        }

                        override fun onNullBinding(name: ComponentName) {
                            mService = null
                            mConnection = null
                            val msg = "Null binding."
                            log { msg }
                            resumeWithExceptionIfActive(continuation, RemoteException(msg))
                        }
                    }
                    RootService.bind(intent, mConnection!!)
                } else {
                    retries = 0
                    mService
                }
            }
        }
    } catch (e: TimeoutCancellationException) {
        // 超时必须转成普通异常：CancellationException 会被协程框架静默吞掉，
        // 调用方（runCatching/getOrElse）将无感知地拿到默认值且不留任何日志
        throw RemoteException("Bind timeout after ${BIND_TIMEOUT_MS}ms, retries: $retries.")
    }

    /**
     * Destroy the service.
     */
    fun destroyService(killDaemon: Boolean = false) {
        log { "Trying to destroy the service..." }
        if (killDaemon) {
            if (mConnection != null) {
                RootService.unbind(mConnection!!)
            }
            RootService.stopOrTask(intent)
        }

        mConnection = null
        mService = null
    }

    private suspend fun getService(): IRemoteRootService = mutex.withLock {
        return tryOnScope(
            block = {
                withMainContext {
                    if (mService == null) {
                        val msg = "Service is null, trying to bind: $retries."
                        log { msg }
                        bindService()
                    } else if (mService!!.asBinder().isBinderAlive.not()) {
                        mService = null
                        val msg = "Service is dead, trying to bind: $retries."
                        log { msg }
                        bindService()
                    } else {
                        mService!!
                    }
                }
            },
            onException = {
                withMainContext {
                    mService = null
                    val msg = it.message
                    if (msg != null)
                        log { msg }
                    bindService()
                }
            }
        )
    }

    suspend fun readStatFs(path: String): StatFsParcelable = runCatching { getService().readStatFs(path) }.onFailure(onFailure).getOrElse { StatFsParcelable() }

    suspend fun mkdirs(path: String): Boolean = runCatching { getService().mkdirs(path) }.onFailure(onFailure).getOrElse { false }

    suspend fun copyRecursively(path: String, targetPath: String, overwrite: Boolean): Boolean =
        runCatching { getService().copyRecursively(path, targetPath, overwrite) }.onFailure(onFailure).getOrElse { false }

    suspend fun copyTo(path: String, targetPath: String, overwrite: Boolean): Boolean =
        runCatching { getService().copyTo(path, targetPath, overwrite) }.onFailure(onFailure).getOrElse { false }

    suspend fun renameTo(src: String, dst: String): Boolean = runCatching { getService().renameTo(src, dst) }.onFailure(onFailure).getOrElse { false }

    suspend fun writeText(text: String, dst: String): Boolean = runCatching {
        var isSuccess = true
        val tmpFilePath = "${context.cacheDir.path}/tmp"
        val tmpFile = File(tmpFilePath)
        tmpFile.writeText(text)
        if (getService().mkdirs(PathUtil.getParentPath(dst)).not()) isSuccess = false
        if (getService().copyTo(tmpFilePath, dst, true).not()) isSuccess = false
        tmpFile.deleteRecursively()
        isSuccess
    }.onFailure(onFailure).getOrElse { false }

    suspend fun writeBytes(bytes: ByteArray, dst: String): Boolean = runCatching {
        var isSuccess = true
        val tmpFilePath = "${context.cacheDir.path}/tmp"
        val tmpFile = File(tmpFilePath)
        tmpFile.writeBytes(bytes)
        getService().mkdirs(PathUtil.getParentPath(dst))
        isSuccess = isSuccess and getService().copyTo(tmpFilePath, dst, true)
        tmpFile.deleteRecursively()
        isSuccess
    }.onFailure(onFailure).getOrElse { false }

    suspend fun exists(path: String): Boolean = runCatching { getService().exists(path) }.onFailure(onFailure).getOrElse { false }

    suspend fun createNewFile(path: String): Boolean = runCatching { getService().createNewFile(path) }.onFailure(onFailure).getOrElse { false }

    suspend fun deleteRecursively(path: String): Boolean = runCatching { getService().deleteRecursively(path) }.onFailure(onFailure).getOrElse { false }

    suspend fun listFilePaths(path: String, listFiles: Boolean = true, listDirs: Boolean = true): List<String> =
        runCatching { getService().listFilePaths(path, listFiles, listDirs) }.onFailure(onFailure).getOrElse { listOf() }

    private fun readFromParcel(pfd: ParcelFileDescriptor, block: (Parcel) -> Unit) = run {
        val bytes = ParcelFileDescriptor.AutoCloseInputStream(pfd).use { it.readBytes() }
        val parcel = Parcel.obtain()
        try {
            parcel.unmarshall(bytes, 0, bytes.size)
            parcel.setDataPosition(0)
            block(parcel)
        } finally {
            parcel.recycle()
        }
    }

    suspend fun readText(path: String): String = runCatching {
        val pfd = getService().readText(path)
        var text: String? = null
        readFromParcel(pfd) {
            text = it.readString()
        }
        text ?: ""
    }.onFailure(onFailure).getOrElse { "" }

    suspend fun readBytes(src: String): ByteArray = runCatching {
        val pfd = getService().readBytes(src)
        var bytes = ByteArray(0)
        readFromParcel(pfd) {
            bytes = ByteArray(it.readInt())
            it.readByteArray(bytes)
        }
        bytes
    }.onFailure(onFailure).getOrElse { ByteArray(0) }

    suspend fun calculateSize(path: String): Long = runCatching { getService().calculateSize(path) }.onFailure(onFailure).getOrElse { 0 }

    suspend fun clearEmptyDirectoriesRecursively(path: String) = runCatching { getService().clearEmptyDirectoriesRecursively(path) }.onFailure(onFailure)

    suspend fun setAllPermissions(src: String) = runCatching { getService().setAllPermissions(src) }.onFailure(onFailure)

    /**
     * Get the uid and gid of the file/directory
     *
     * @param path
     * @return Uid to Gid
     */
    suspend fun getUidGid(path: String): Pair<UInt, UInt> = runCatching { getService().getUidGid(path).let { it[0].toUInt() to it[1].toUInt() } }.onFailure(onFailure).getOrElse { UInt.MAX_VALUE to UInt.MAX_VALUE }

    suspend fun getInstalledPackagesAsUser(flags: Int, userId: Int): List<PackageInfo> = runCatching {
        val pfd = getService().getInstalledPackagesAsUser(flags, userId)
        val packages = mutableListOf<PackageInfo>()
        readFromParcel(pfd) {
            it.readTypedList(packages, PackageInfo.CREATOR)
        }
        packages
    }.onFailure(onFailure).getOrElse { listOf() }

    suspend fun getPackageInfoAsUser(packageName: String, flags: Int, userId: Int) =
        runCatching { getService().getPackageInfoAsUser(packageName, flags, userId) }.onFailure(onFailure).getOrNull()

    suspend fun grantRuntimePermission(packageName: String, permName: String, user: UserHandle) =
        runCatching { getService().grantRuntimePermission(packageName, permName, user) }.withLog()

    suspend fun revokeRuntimePermission(packageName: String, permName: String, user: UserHandle) =
        runCatching { getService().revokeRuntimePermission(packageName, permName, user) }.withLog()

    suspend fun getPermissionFlags(packageName: String, permName: String, user: UserHandle) =
        runCatching { getService().getPermissionFlags(packageName, permName, user) }.onFailure(onFailure).getOrElse { 0 }

    suspend fun updatePermissionFlags(packageName: String, permName: String, user: UserHandle, flagMask: Int, flagValues: Int) =
        runCatching { getService().updatePermissionFlags(packageName, permName, user, flagMask, flagValues) }.onFailure(onFailure)

    suspend fun getPackageSourceDir(packageName: String, userId: Int): List<String> =
        runCatching { getService().getPackageSourceDir(packageName, userId) }.onFailure(onFailure).getOrElse { listOf() }

    suspend fun queryInstalled(packageName: String, userId: Int): Boolean =
        runCatching { getService().queryInstalled(packageName, userId) }.onFailure(onFailure).getOrElse { false }

    suspend fun getPackageUid(packageName: String, userId: Int): Int =
        runCatching { getService().getPackageUid(packageName, userId) }.onFailure(onFailure).getOrElse { -1 }

    suspend fun getUserHandle(userId: Int): UserHandle? = runCatching { getService().getUserHandle(userId) }.onFailure(onFailure).getOrNull()

    suspend fun queryStatsForPackage(packageInfo: PackageInfo, user: UserHandle): StorageStatsParcelable? =
        runCatching { getService().queryStatsForPackage(packageInfo, user) }.onFailure(onFailure).getOrNull()

    suspend fun getUsers(): List<UserInfo> = runCatching { getService().users }.onFailure(onFailure).getOrElse { listOf() }

    suspend fun walkFileTree(path: String): List<PathParcelable> = runCatching {
        val pfd = getService().walkFileTree(path)
        val list = mutableListOf<PathParcelable>()
        readFromParcel(pfd) {
            it.readTypedList(list, PathParcelable.CREATOR)
        }
        list
    }.onFailure(onFailure).getOrElse { listOf() }

    /**
     * 严格扫描文件树；任何异常都会返回 ok=false，而不是空列表。
     * 调用方必须把失败视为不可增量，保守回退全量。
     */
    private fun readStrictFileTreeScanResult(pfd: ParcelFileDescriptor): StrictFileTreeScanResult {
        val result = ParcelFileDescriptor.AutoCloseInputStream(pfd).use { input ->
            SnapshotScanDiskList.read(input, context.cacheDir, SnapshotScanSqliteIndex(context.cacheDir))
        }
        val summary = result.summary
        val disk = result.entries
        if (disk != null) synchronized(openSnapshotScans) { openSnapshotScans[disk] = true }
        val entries = if (disk == null) emptyList() else object : AbstractList<SnapshotEntryParcelable>() {
            override val size: Int get() = disk.size
            override fun get(index: Int): SnapshotEntryParcelable = disk[index].let {
                SnapshotEntryParcelable(it.path, it.type.ordinal, it.size, it.mtime, it.mode, it.uid, it.gid,
                    it.symlinkTarget, it.contentSha256, it.dev, it.inode, it.mtimeNanos)
            }
        }
        log { "Snapshot scan result ok=${summary.ok} entries=${summary.entryCount} diskBytes=${disk?.diskBytes ?: 0} " +
            "hashedBytes=${summary.hashedBytes} reusedFiles=${summary.reusedFiles} clientCacheEncodedBytes<=${SnapshotScanDiskList.CACHE_BYTES} cacheEntries<=${SnapshotScanDiskList.CACHE_ENTRIES} " +
            "skippedSpecialFiles=${summary.skippedSpecialFiles} skippedSpecialExamples=${summary.skippedSpecialExamples} error=${summary.error}" }
        return StrictFileTreeScanResult(summary.ok, entries, summary.error, summary.hashedBytes, summary.reusedFiles,
            summary.skippedSpecialFiles, summary.skippedSpecialExamples, disk)
    }

    suspend fun getSnapshotScanDiagnostics(): SnapshotScanDiagnostics = withContext(Dispatchers.IO) {
        readJsonResult(getService().snapshotScanDiagnostics, SnapshotScanDiagnostics::class.java)
    }

    private suspend fun withScanDiagnostics(path: String, scan: suspend (IRemoteRootService) -> StrictFileTreeScanResult): StrictFileTreeScanResult =
        withContext(Dispatchers.IO) {
            try {
                coroutineScope {
                    val service = getService()
                    lastScanDiagnostics = null
                    val monitor = launch(Dispatchers.IO) {
                        while (isActive) {
                            try {
                                val status = readJsonResult(service.snapshotScanDiagnostics, SnapshotScanDiagnostics::class.java)
                                lastScanDiagnostics = status
                                log { "Snapshot scan progress ${Gson().toJson(status)}" }
                            } catch (failure: CancellationException) { throw failure }
                            catch (failure: Exception) {
                                log { "Snapshot scan diagnostics unavailable source=$path reason=${failure.message}${scanStatus()}" }
                            }
                            delay(2000)
                        }
                    }
                    try { scan(service) } finally { monitor.cancelAndJoin() }
                }
            } catch (failure: CancellationException) { throw failure }
            catch (failure: Exception) {
                onFailure(failure)
                val error = "Snapshot scan transport failed source=$path${scanStatus()}\n${failure.stackTraceToString()}"
                log { error }
                StrictFileTreeScanResult(ok = false, entries = emptyList(), error = error)
            }
        }

    private suspend fun <T> withBinderTimeout(
        operation: String,
        timeoutMs: Long = com.xayah.core.util.ExecutionTimeoutUtil.DEFAULT_BINDER_TIMEOUT_MS,
        onCancel: (() -> Unit)? = null,
        block: () -> T,
    ): T = com.xayah.core.util.ExecutionTimeoutUtil.runBlockingCancellable(
        timeoutMs = timeoutMs,
        operation = "binder:$operation",
        onCancel = onCancel,
        block = block,
    )

    suspend fun scanFileTreeStrict(path: String): StrictFileTreeScanResult = withScanDiagnostics(path) {
        withBinderTimeout("scanFileTreeStrict", com.xayah.core.util.ExecutionTimeoutUtil.LONG_BINDER_TIMEOUT_MS) {
            readStrictFileTreeScanResult(it.scanFileTreeStrict(path))
        }
    }

    suspend fun scanFileTreeStrictWithFilters(
        path: String,
        prunedRelativeDirs: List<String>,
        excludedPatterns: List<String>,
        previous: List<FileSnapshotChainUtil.SnapshotEntry> = emptyList(),
        forceHashPaths: Set<String> = emptySet(),
    ): StrictFileTreeScanResult = withScanDiagnostics(path) { service ->
        val indexFile = if (previous.isEmpty()) null else File.createTempFile("scan-", ".idx", context.cacheDir)
        try {
            if (indexFile != null) SnapshotHashIndex.write(indexFile.outputStream(), previous, forceHashPaths)
            indexFile?.let { ParcelFileDescriptor.open(it, ParcelFileDescriptor.MODE_READ_ONLY) }.use { fd ->
                withBinderTimeout(
                    operation = "scanFileTreeStrictWithFilters",
                    timeoutMs = com.xayah.core.util.ExecutionTimeoutUtil.LONG_BINDER_TIMEOUT_MS,
                    onCancel = { runCatching { fd?.close() } },
                ) {
                    readStrictFileTreeScanResult(service.scanFileTreeStrictWithFilters(
                        path, prunedRelativeDirs.toTypedArray(), excludedPatterns.toTypedArray(), fd,
                    ))
                }
            }
        } finally {
            indexFile?.delete()
        }
    }

    /**
     * 批量恢复权限/属主/mtime。按文件与软链接优先、目录由深到浅排序，再分块跨 Binder，
     * 避免单次 Binder 事务超限，也避免先收紧父目录权限导致子项无法恢复。
     */
    suspend fun applySnapshotMetadata(entries: List<SnapshotEntryParcelable>): Boolean {
        if (entries.isEmpty()) return true
        val ordered = entries.sortedWith(
            compareBy<SnapshotEntryParcelable> { if (it.type == SnapshotEntryParcelable.TYPE_DIR) 1 else 0 }
                .thenByDescending { it.path.count { c -> c == '/' } }
                .thenBy { it.path }
        )
        return runCatching {
            val service = getService()
            ordered.chunked(64).all { chunk ->
                withBinderTimeout("applySnapshotMetadata") {
                    service.applySnapshotMetadata(chunk.toTypedArray())
                }
            }
        }.onFailure(onFailure).getOrElse { false }
    }
    suspend fun movePathStrict(src: String, dst: String): Boolean =
        runCatching {
            val service = getService()
            withBinderTimeout("movePathStrict") { service.movePathStrict(src, dst) }
        }.onFailure(onFailure).getOrElse { false }

    suspend fun mkdirsStrict(path: String): Boolean =
        runCatching {
            val service = getService()
            withBinderTimeout("mkdirsStrict") { service.mkdirsStrict(path) }
        }.onFailure(onFailure).getOrElse { false }

    suspend fun deletePathStrict(path: String): Boolean {
        val service = runCatching { getService() }.onFailure(onFailure).getOrNull() ?: return false
        return runCatching {
            withBinderTimeout("deletePathStrict") { service.deletePathStrict(path) }
        }.onFailure(onFailure).getOrElse { false }
    }

    suspend fun createSnapshotStage(stage: String): Boolean {
        val service = getService()
        return withBinderTimeout("createSnapshotStage") { service.createSnapshotStage(stage) }
    }

    suspend fun extractSnapshotStream(
        input: ParcelFileDescriptor, plan: ParcelFileDescriptor, stage: String, compressionType: String,
    ): Boolean {
        val service = getService()
        return withBinderTimeout(
            operation = "extractSnapshotStream",
            timeoutMs = com.xayah.core.util.ExecutionTimeoutUtil.LONG_BINDER_TIMEOUT_MS,
            onCancel = {
                runCatching { input.close() }
                runCatching { plan.close() }
            },
        ) {
            service.extractSnapshotStream(input, plan, stage, compressionType)
        }
    }

    suspend fun verifySnapshotArchive(
        input: ParcelFileDescriptor, plan: ParcelFileDescriptor, compressionType: String,
    ): SnapshotTar.VerificationResult {
        val service = getService()
        return withBinderTimeout(
            operation = "verifySnapshotArchive",
            timeoutMs = com.xayah.core.util.ExecutionTimeoutUtil.LONG_BINDER_TIMEOUT_MS,
            onCancel = {
                runCatching { input.close() }
                runCatching { plan.close() }
            },
        ) {
            readJsonResult(service.verifySnapshotArchive(input, plan, compressionType), SnapshotTar.VerificationResult::class.java)
        }
    }

    suspend fun installSnapshotTree(
        stage: String, dst: String, manifest: ParcelFileDescriptor, clean: Boolean,
        protectedNames: List<String>, uid: Int, gid: Int,
    ): Boolean {
        val service = getService()
        return withBinderTimeout(
            operation = "installSnapshotTree",
            timeoutMs = com.xayah.core.util.ExecutionTimeoutUtil.LONG_BINDER_TIMEOUT_MS,
            onCancel = { runCatching { manifest.close() } },
        ) {
            service.installSnapshotTree(stage, dst, manifest, clean, protectedNames.toTypedArray(), uid, gid)
        }
    }

    suspend fun finishSnapshotInstall(stage: String, commit: Boolean): Boolean {
        val service = getService()
        return withBinderTimeout("finishSnapshotInstall") { service.finishSnapshotInstall(stage, commit) }
    }

    suspend fun getPackageArchiveInfo(path: String): PackageInfo? = runCatching { getService().getPackageArchiveInfo(path) }.onFailure(onFailure).getOrNull()

    suspend fun getPackageSsaidAsUser(packageName: String, uid: Int, userId: Int): String =
        runCatching { getService().getPackageSsaidAsUser(packageName, uid, userId) ?: "" }.onFailure(onFailure).getOrElse { "" }

    suspend fun setPackageSsaidAsUser(packageName: String, uid: Int, userId: Int, ssaid: String) =
        runCatching { getService().setPackageSsaidAsUser(packageName, uid, userId, ssaid) }.onFailure(onFailure)

    suspend fun randomizeGaid(): Boolean =
        runCatching { getService().randomizeGaid() }.onFailure(onFailure).getOrElse { false }

    suspend fun setDisplayPowerMode(mode: Int) =
        runCatching { getService().setDisplayPowerMode(mode) }.onFailure(onFailure)

    suspend fun getScreenOffTimeout() =
        runCatching { getService().getScreenOffTimeout() }.onFailure(onFailure).getOrElse { DEFAULT_TIMEOUT }

    suspend fun setScreenOffTimeout(timeout: Int) =
        runCatching { getService().setScreenOffTimeout(timeout) }.onFailure(onFailure)

    suspend fun forceStopPackageAsUser(packageName: String, userId: Int) =
        runCatching { getService().forceStopPackageAsUser(packageName, userId) }.onFailure(onFailure)

    /** The token is returned even if cancellation arrives during stop verification, so finally can release it. */
    suspend fun beginPackageQuiescence(packageName: String, userId: Int): PackageBackupQuiescenceReport =
        withContext(Dispatchers.IO + NonCancellable) {
            val service = getService()
            val owner = Binder()
            val report = readJsonResult(service.beginPackageQuiescence(packageName, userId, owner), PackageBackupQuiescenceReport::class.java)
            check(report.state == "ACTIVE" && report.remaining.isEmpty()) { "Backup stop verification failed: $report" }
            quiescenceSessions[report.token] = ClientQuiescence(owner, service, report)
            report
        }

    suspend fun assertPackageQuiescence(packageName: String, userId: Int): PackageBackupQuiescenceReport? =
        withContext(Dispatchers.IO) {
            val session = quiescenceSessions.values.firstOrNull {
                it.report.packageName == packageName && it.report.userId == userId
            }
            val service = session?.service ?: getService()
            val report: PackageBackupQuiescenceReport? = readJsonResult(
                service.assertPackageQuiescence(packageName, userId), PackageBackupQuiescenceReport::class.java,
            )
            check(session == null || report != null) { "Backup guard was lost: package=$packageName user=$userId token=${session?.report?.token}" }
            report
        }

    suspend fun finishPackageQuiescence(token: String): PackageBackupQuiescenceReport? =
        withContext(Dispatchers.IO + NonCancellable) {
            val session = quiescenceSessions.remove(token) ?: return@withContext null
            readJsonResult(session.service.finishPackageQuiescence(token), PackageBackupQuiescenceReport::class.java)
        }

    suspend fun setApplicationEnabledSetting(packageName: String, newState: Int, flags: Int, userId: Int, callingPackage: String?) =
        runCatching { getService().setApplicationEnabledSetting(packageName, newState, flags, userId, callingPackage) }.onFailure(onFailure)

    suspend fun getApplicationEnabledSetting(packageName: String, userId: Int): Int? =
        runCatching { getService().getApplicationEnabledSetting(packageName, userId) }.onFailure(onFailure).getOrNull()

    suspend fun getPermissions(packageInfo: PackageInfo): List<PackagePermission> =
        runCatching { getService().getPermissions(packageInfo) }.onFailure(onFailure).getOrElse { listOf() }

    suspend fun setOpsMode(code: Int, uid: Int, packageName: String?, mode: Int) =
        runCatching { getService().setOpsMode(code, uid, packageName, mode) }.withLog()

    suspend fun calculateMD5(src: String): String? =
        runCatching { getService().calculateMD5(src) }.onFailure(onFailure).getOrNull()

    suspend fun writeJson(data: Any, dst: String): ShellResult = runCatching {
        var isSuccess: Boolean
        val out = mutableListOf<String>()

        writeText(text = gsonUtil.toJson(data), dst = dst).also {
            isSuccess = it
            if (isSuccess) {
                out.add("Succeed to write configs: $dst")
            } else {
                out.add("Failed to write configs: $dst")
            }
        }
        setAllPermissions(src = dst)

        ShellResult(code = if (isSuccess) 0 else -1, input = listOf(), out = out)
    }.onFailure(onFailure).getOrElse { ShellResult(code = -1, input = listOf(), out = listOf()) }

    suspend inline fun <reified T> readJson(src: String): T? = runCatching<T?> {
        val json = readText(path = src)
        gsonUtil.fromJson<T>(json, object : TypeToken<T>() {}.type)
    }.onFailure(onFailure).getOrNull()

    @OptIn(ExperimentalSerializationApi::class)
    suspend inline fun <reified T> writeProtoBuf(data: T, dst: String): ShellResult = runCatching {
        var isSuccess: Boolean
        val out = mutableListOf<String>()

        val bytes = ProtoBuf.encodeToByteArray<T>(data)
        writeBytes(bytes = bytes, dst = dst).also {
            isSuccess = it
            if (isSuccess) {
                out.add("Succeed to write configs: $dst")
            } else {
                out.add("Failed to write configs: $dst")
            }
        }
        setAllPermissions(src = dst)

        ShellResult(code = if (isSuccess) 0 else -1, input = listOf(), out = out)
    }.onFailure(onFailure).getOrElse { ShellResult(code = -1, input = listOf(), out = listOf()) }

    /**
     * @see <a href="https://github.com/Kotlin/kotlinx.serialization/issues/2185#issuecomment-1420612365">Unsupported start group or end group wire type: 7</a>
     */
    @OptIn(ExperimentalSerializationApi::class)
    suspend inline fun <reified T> readProtoBuf(src: String): T? = runCatching<T?> {
        val bytes = readBytes(src = src)
        ProtoBuf.decodeFromByteArray<T>(bytes)
    }.onFailure(onFailure).getOrNull()
}
