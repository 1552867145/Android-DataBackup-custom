package com.xayah.core.rootservice.impl

import android.annotation.TargetApi
import android.app.ActivityManagerHidden
import android.app.ActivityThread
import android.app.AppOpsManager
import android.app.AppOpsManagerHidden
import android.app.usage.StorageStatsManager
import android.content.Context
import android.content.pm.IPackageManager
import android.content.pm.PackageInfo
import android.content.pm.PackageManager
import android.content.pm.PackageManager.PackageInfoFlags
import android.content.pm.PackageManagerHidden
import android.content.pm.PermissionInfo
import android.content.pm.UserInfo
import android.os.Build
import android.os.IBinder
import android.os.Parcel
import android.os.ParcelFileDescriptor
import android.os.ServiceManager
import android.os.StatFs
import android.os.UserHandle
import android.os.UserHandleHidden
import android.os.UserManagerHidden
import android.system.ErrnoException
import android.system.Os
import android.system.OsConstants
import android.util.Log
import android.view.SurfaceControlHidden
import androidx.core.content.pm.PermissionInfoCompat
import com.android.server.display.DisplayControl
import com.topjohnwu.superuser.ShellUtils
import com.google.gson.stream.JsonReader
import com.google.gson.Gson
import com.xayah.core.datastore.ConstantUtil.DEFAULT_IDLE_TIMEOUT
import com.xayah.core.hiddenapi.castTo
import com.xayah.core.model.database.PackagePermission
import com.xayah.core.rootservice.IRemoteRootService
import com.xayah.core.rootservice.parcelables.PathParcelable
import com.xayah.core.rootservice.parcelables.SnapshotEntryParcelable
import com.xayah.core.rootservice.parcelables.StatFsParcelable
import com.xayah.core.rootservice.parcelables.StorageStatsParcelable
import com.xayah.core.rootservice.util.ExceptionUtil.tryOn
import com.xayah.core.rootservice.util.ExceptionUtil.tryWithBoolean
import com.xayah.core.rootservice.util.SsaidUtil
import com.xayah.core.util.FileSnapshotChainUtil
import com.xayah.core.util.PackageBackupQuiescenceReport
import com.xayah.core.util.PackageLogicalSnapshot
import com.xayah.core.util.PackageSnapshotTreeValidation
import com.xayah.core.util.SnapshotTar
import com.xayah.core.util.SnapshotHashIndex
import com.xayah.core.util.SnapshotScanStream
import com.xayah.core.util.SnapshotInstaller
import com.xayah.core.util.FileUtil
import com.xayah.core.util.HashUtil
import com.xayah.core.util.PathUtil
import com.xayah.core.util.command.BaseUtil.setAllPermissions
import com.xayah.libnative.NativeLib
import java.io.File
import java.io.IOException
import java.io.FileOutputStream
import java.io.OutputStream
import java.nio.file.FileVisitResult
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.nio.file.SimpleFileVisitor
import java.nio.file.attribute.BasicFileAttributes
import kotlin.io.path.pathString

internal class RemoteRootServiceImpl(private val context: Context) : IRemoteRootService.Stub() {
    private val lock = Any()
    private val snapshotScanDiagnostics by lazy { SnapshotScanDiagnostics(context.cacheDir) }
    private var systemContext: Context
    private var packageManager: PackageManager
    private var packageManagerHidden: PackageManagerHidden
    private var packageManagerService: IPackageManager
    private var userManager: UserManagerHidden
    private var activityManager: ActivityManagerHidden
    private var appOpsManager: AppOpsManagerHidden
    private val scanLock = Any()
    private val installLock = Any()
    // Independent of the file-operation lock: long scans/decompression must not stop restart monitoring.
    private val packageQuiescence by lazy {
        RootPackageQuiescenceManager(
            selfPackage = context.packageName,
            packageUid = { name, user -> packageManagerHidden.getPackageInfoAsUser(name, 0, user).applicationInfo!!.uid },
            packagesForUid = { uid -> packageManager.getPackagesForUid(uid) },
            runningProcesses = { (systemContext.getSystemService(Context.ACTIVITY_SERVICE) as android.app.ActivityManager).runningAppProcesses },
            forceStop = { name, user -> activityManager.forceStopPackageAsUser(name, user) },
        )
    }

    /**
     * 权限定义（protection / protectionFlags）与权限名到 AppOps code 的映射都是**系统级**的，
     * 对所有应用完全一致。原实现对每条 requestedPermission 都调一次
     * [PackageManager.getPermissionInfo]（外加一次 permissionToOpCode），即每个应用 M 次 IPC；
     * 实测单个应用就有 20 条权限，N 个应用 = N×M 次跨进程调用。这里按权限名缓存。
     *
     * 生命周期与 root service 进程一致（每次 bind 重建），权限定义在运行期不会变化，
     * 因此不需要失效策略。
     */
    private val permissionInfoCache = mutableMapOf<String, PermissionInfo?>()
    private val permissionOpCache = mutableMapOf<String, Int>()

    /**
     * [SsaidUtil] 的构造会新建 HandlerThread 并把整个 ssaid 文件读进来解析，
     * 原实现每次查询都 new 一个（线程不 quit、实例不复用），N 个应用就是 N 个线程 + N 次全文件解析。
     * 这里按 userId 复用单例。
     */
    private val ssaidUtilCache = mutableMapOf<Int, SsaidUtil>()

    private fun getCachedPermissionInfo(name: String): PermissionInfo? = when {
        permissionInfoCache.containsKey(name) -> permissionInfoCache[name]
        else -> runCatching { packageManager.getPermissionInfo(name, 0) }.getOrNull().also { permissionInfoCache[name] = it }
    }

    private fun getCachedOpCode(name: String): Int =
        permissionOpCache[name] ?: AppOpsManagerHidden.permissionToOpCode(name).also { permissionOpCache[name] = it }

    private fun getSsaidUtil(userId: Int): SsaidUtil = ssaidUtilCache.getOrPut(userId) { SsaidUtil(userId) }

    private fun getSystemContext(): Context = ActivityThread.systemMain().systemContext

    @TargetApi(Build.VERSION_CODES.O)
    private fun getStorageStatsManager(): StorageStatsManager = systemContext.getSystemService(Context.STORAGE_STATS_SERVICE) as StorageStatsManager

    private fun getUserManager(): UserManagerHidden = UserManagerHidden.get(systemContext).castTo()

    private fun getActivityManager(): ActivityManagerHidden = systemContext.getSystemService(Context.ACTIVITY_SERVICE).castTo()

    private fun getAppOpsManager(): AppOpsManagerHidden = systemContext.getSystemService(Context.APP_OPS_SERVICE).castTo()

    init {
        systemContext = getSystemContext()
        packageManager = systemContext.packageManager
        packageManagerHidden = packageManager.castTo()
        packageManagerService = IPackageManager.Stub.asInterface(ServiceManager.getService("package"))
        userManager = getUserManager()
        activityManager = getActivityManager()
        appOpsManager = getAppOpsManager()
    }

    override fun readStatFs(path: String): StatFsParcelable = synchronized(lock) {
        val statFs = StatFs(path)
        StatFsParcelable(statFs.availableBytes, statFs.totalBytes)
    }

    override fun mkdirs(path: String): Boolean = synchronized(lock) {
        tryOn(
            block = {
                val file = File(path)
                if (file.exists().not()) file.mkdirs() else true
            },
            onException = { false }
        )
    }

    override fun copyRecursively(path: String, targetPath: String, overwrite: Boolean): Boolean = synchronized(lock) {
        tryOn(block = { File(path).copyRecursively(target = File(targetPath), overwrite = overwrite) }, onException = { false })
    }

    override fun copyTo(path: String, targetPath: String, overwrite: Boolean): Boolean = synchronized(lock) {
        tryWithBoolean {
            File(path).copyTo(target = File(targetPath), overwrite = overwrite)
        }
    }

    override fun renameTo(src: String, dst: String): Boolean = synchronized(lock) {
        runCatching { File(src).renameTo(File(dst)) }.getOrElse { false }
    }

    override fun exists(path: String): Boolean = synchronized(lock) {
        tryOn(block = { File(path).exists() }, onException = { false })
    }

    override fun createNewFile(path: String): Boolean = synchronized(lock) {
        tryOn(block = { File(path).createNewFile() }, onException = { false })
    }

    override fun deleteRecursively(path: String): Boolean = synchronized(lock) {
        tryOn(block = { deletePathStrictInternal(path) }, onException = { false })
    }

    override fun listFilePaths(path: String, listFiles: Boolean, listDirs: Boolean): List<String> = synchronized(lock) {
        FileUtil.listFilePaths(path = path, listFiles = listFiles, listDirs = listDirs)
    }

    private fun writeToParcel(block: (Parcel) -> Unit): ParcelFileDescriptor {
        val parcel = Parcel.obtain()
        var tmpFile: File? = null
        try {
            parcel.setDataPosition(0)
            block(parcel)
            tmpFile = File.createTempFile("databackup-parcel-", ".tmp", context.cacheDir)
            tmpFile.writeBytes(parcel.marshall())
            return ParcelFileDescriptor.open(tmpFile, ParcelFileDescriptor.MODE_READ_WRITE)
        } finally {
            tmpFile?.delete()
            parcel.recycle()
        }
    }

    private fun writeJsonResult(value: Any?): ParcelFileDescriptor {
        val tmpFile = File.createTempFile("databackup-result-", ".json", context.cacheDir)
        try {
            tmpFile.bufferedWriter(Charsets.UTF_8).use { Gson().toJson(value, it) }
            return ParcelFileDescriptor.open(tmpFile, ParcelFileDescriptor.MODE_READ_ONLY)
        } finally {
            tmpFile.delete() // The opened descriptor owns the unlinked result until the client closes it.
        }
    }

    override fun readText(path: String): ParcelFileDescriptor = synchronized(lock) {
        writeToParcel { parcel ->
            parcel.writeString(FileUtil.readText(path))
        }
    }

    override fun readBytes(path: String): ParcelFileDescriptor =
        synchronized(lock) {
            writeToParcel { parcel ->
                val bytes = tryOn(
                    block = {
                        File(path).readBytes()
                    },
                    onException = {
                        ByteArray(0)
                    }
                )
                parcel.writeInt(bytes.size)
                parcel.writeByteArray(bytes)
            }
        }

    override fun calculateSize(path: String): Long = synchronized(lock) {
        NativeLib.calculateSize(path)
    }

    override fun clearEmptyDirectoriesRecursively(path: String) = synchronized(lock) {
        tryOn {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                clearEmptyDirectoriesRecursivelyApi26(path)
            } else {
                clearEmptyDirectoriesRecursivelyApi24(path)
            }
        }
    }

    private fun clearEmptyDirectoriesRecursivelyApi24(path: String) {
        val dir = File(path)
        if (dir.isDirectory) {
            dir.listFiles()?.also { items ->
                if (items.isEmpty()) {
                    dir.delete()
                } else {
                    items.forEach {
                        clearEmptyDirectoriesRecursivelyApi24(it.absolutePath)
                    }
                }
            }
        }
    }

    @TargetApi(Build.VERSION_CODES.O)
    private fun clearEmptyDirectoriesRecursivelyApi26(path: String) {
        Files.walkFileTree(Paths.get(path), object : SimpleFileVisitor<Path>() {
            override fun preVisitDirectory(dir: Path?, attrs: BasicFileAttributes?): FileVisitResult {
                if (dir != null && attrs != null) {
                    if (Files.isDirectory(dir) && Files.list(dir).count() == 0L) {
                        // Empty dir
                        Files.delete(dir)
                    }
                }
                return FileVisitResult.CONTINUE
            }

            override fun visitFile(file: Path?, attrs: BasicFileAttributes?): FileVisitResult {
                return FileVisitResult.CONTINUE
            }

            override fun visitFileFailed(file: Path?, exc: IOException?): FileVisitResult {
                return FileVisitResult.CONTINUE
            }

            override fun postVisitDirectory(dir: Path?, exc: IOException?): FileVisitResult {
                return FileVisitResult.CONTINUE
            }
        })
    }

    override fun setAllPermissions(src: String): Unit = synchronized(lock) { File(src).setAllPermissions() }

    override fun getUidGid(path: String): IntArray = synchronized(lock) {
        NativeLib.getUidGid(path)
    }

    /**
     * AIDL limits transaction to 1M which means it may throw [android.os.TransactionTooLargeException]
     * when the package list is too large. So we just make it parcelable and write into tmp file to avoid that.
     */
    override fun getInstalledPackagesAsUser(flags: Int, userId: Int): ParcelFileDescriptor = synchronized(lock) {
        writeToParcel { parcel ->
            val packages = packageManagerHidden.getInstalledPackagesAsUser(flags, userId)
            parcel.writeTypedList(packages)
        }
    }

    override fun getPackageInfoAsUser(packageName: String, flags: Int, userId: Int): PackageInfo =
        synchronized(lock) { packageManagerHidden.getPackageInfoAsUser(packageName, flags, userId) }

    override fun grantRuntimePermission(packageName: String, permName: String, user: UserHandle) {
        synchronized(lock) {
            packageManagerHidden.grantRuntimePermission(packageName, permName, user)
        }
    }

    override fun revokeRuntimePermission(packageName: String, permName: String, user: UserHandle) {
        synchronized(lock) {
            packageManagerHidden.revokeRuntimePermission(packageName, permName, user)
        }
    }

    override fun getPermissionFlags(packageName: String, permName: String, user: UserHandle) =
        synchronized(lock) { packageManagerHidden.getPermissionFlags(permName, packageName, user) }

    override fun updatePermissionFlags(packageName: String, permName: String, user: UserHandle, flagMask: Int, flagValues: Int) {
        synchronized(lock) {
            packageManagerHidden.updatePermissionFlags(permName, packageName, flagMask, flagValues, user)
        }
    }

    override fun getPackageSourceDir(packageName: String, userId: Int): List<String> = synchronized(lock) {
        runCatching {
            val sourceDirList = mutableListOf<String>()
            val packageInfo = packageManagerHidden.getPackageInfoAsUser(packageName, 0, userId)
            sourceDirList.add(packageInfo.applicationInfo!!.sourceDir)
            val splitSourceDirs = packageInfo.applicationInfo!!.splitSourceDirs
            if (!splitSourceDirs.isNullOrEmpty()) for (i in splitSourceDirs) sourceDirList.add(i)
            sourceDirList
        }.getOrElse { listOf() }
    }

    override fun queryInstalled(packageName: String, userId: Int): Boolean = synchronized(lock) {
        tryWithBoolean {
            packageManagerHidden.getPackageInfoAsUser(packageName, 0, userId)
        }
    }

    override fun getPackageUid(packageName: String, userId: Int): Int = synchronized(lock) {
        runCatching {
            packageManagerHidden.getPackageInfoAsUser(packageName, 0, userId).applicationInfo!!.uid
        }.getOrElse { -1 }
    }

    override fun getUserHandle(userId: Int): UserHandle = synchronized(lock) {
        UserHandleHidden.of(userId)
    }

    private fun queryStatsForPackageApi24(packageInfo: PackageInfo, user: UserHandle): StorageStatsParcelable {
        val userHandle: UserHandleHidden = user.castTo()
        // https://cs.android.com/android/platform/superproject/+/android-8.0.0_r51:frameworks/base/services/core/java/com/android/server/pm/Installer.java;l=225
        // https://cs.android.com/android/platform/superproject/+/android-8.0.0_r51:frameworks/native/cmds/installd/InstalldNativeService.cpp;l=1340
        // https://cs.android.com/android/platform/superproject/+/android-8.0.0_r51:frameworks/base/services/usage/java/com/android/server/usage/StorageStatsService.java;l=439
        // https://cs.android.com/android/platform/superproject/+/android-8.0.0_r51:frameworks/base/core/java/android/app/usage/StorageStats.java;l=31
        val userDir = "${PathUtil.getPackageUserDir(userHandle.identifier)}/${packageInfo.packageName}"
        val userCacheDir = "$userDir/cache"
        val userCodeCacheDir = "$userDir/code_cache"
        val dataDir = "${PathUtil.getPackageDataDir(userHandle.identifier)}/${packageInfo.packageName}"
        val dataCacheDir = "$dataDir/cache"
        val dataCodeCacheDir = "$dataDir/code_cache"
        val obbDir = "${PathUtil.getPackageObbDir(userHandle.identifier)}/${packageInfo.packageName}"
        val obbCacheDir = "$obbDir/cache"
        val obbCodeCacheDir = "$obbDir/code_cache"
        val mediaDir = "${PathUtil.getPackageMediaDir(userHandle.identifier)}/${packageInfo.packageName}"
        val mediaCacheDir = "$mediaDir/cache"
        val mediaCodeCacheDir = "$mediaDir/code_cache"

        val appDirSize = runCatching { FileUtil.calculateSize(PathUtil.getParentPath(packageInfo.applicationInfo!!.sourceDir)) }.getOrElse { 0 }
        val cacheDirSize = FileUtil.calculateSize(userCacheDir) + FileUtil.calculateSize(userCodeCacheDir) +
                FileUtil.calculateSize(dataCacheDir) + FileUtil.calculateSize(dataCodeCacheDir) +
                FileUtil.calculateSize(obbCacheDir) + FileUtil.calculateSize(obbCodeCacheDir) +
                FileUtil.calculateSize(mediaCacheDir) + FileUtil.calculateSize(mediaCodeCacheDir)
        val dataDirSize = FileUtil.calculateSize(userDir) + FileUtil.calculateSize(dataDir) + FileUtil.calculateSize(obbDir) + FileUtil.calculateSize(mediaDir) - cacheDirSize
        return StorageStatsParcelable(
            appDirSize,
            cacheDirSize,
            dataDirSize,
            0,
        )
    }

    @TargetApi(Build.VERSION_CODES.O)
    fun queryStatsForPackageApi26(packageInfo: PackageInfo, user: UserHandle): StorageStatsParcelable {
        val stats = runCatching { getStorageStatsManager().queryStatsForPackage(packageInfo.applicationInfo!!.storageUuid, packageInfo.packageName, user) }.getOrNull()

        return StorageStatsParcelable(
            stats?.appBytes ?: 0,
            stats?.cacheBytes ?: 0,
            stats?.dataBytes ?: 0,
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) stats?.externalCacheBytes ?: 0 else 0,
        )
    }

    override fun queryStatsForPackage(packageInfo: PackageInfo, user: UserHandle): StorageStatsParcelable? = synchronized(lock) {
        runCatching {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                queryStatsForPackageApi26(packageInfo, user)
            } else {
                queryStatsForPackageApi24(packageInfo, user)
            }
        }.getOrNull()
    }

    override fun getUsers(): List<UserInfo> = synchronized(lock) {
        tryOn(
            block = {
                userManager.users
            },
            onException = {
                listOf()
            }
        )
    }

    override fun walkFileTree(path: String): ParcelFileDescriptor = synchronized(lock) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            walkFileTreeApi26(path)
        } else {
            walkFileTreeApi24(path)
        }
    }

    private fun walkFileTreeApi24(path: String): ParcelFileDescriptor {
        fun walkFileTreeRecursively(path: String): List<PathParcelable> {
            val pathParcelableList = mutableListOf<PathParcelable>()
            val file = File(path)
            if (file.isFile) {
                pathParcelableList.add(PathParcelable(file.absolutePath))
            } else if (file.isDirectory) {
                for (item in file.listFiles()!!) {
                    pathParcelableList.addAll(walkFileTreeRecursively(item.absolutePath))
                }
            }
            return pathParcelableList
        }
        return writeToParcel { parcel ->
            parcel.writeTypedList(
                tryOn(
                    block = { walkFileTreeRecursively(path) },
                    onException = {
                        listOf()
                    },
                )
            )
        }
    }

    @TargetApi(Build.VERSION_CODES.O)
    private fun walkFileTreeApi26(path: String): ParcelFileDescriptor = writeToParcel { parcel ->
        parcel.writeTypedList(
            tryOn(
                block = {
                    val pathParcelableList = mutableListOf<PathParcelable>()
                    Files.walkFileTree(Paths.get(path), object : SimpleFileVisitor<Path>() {
                        override fun preVisitDirectory(dir: Path?, attrs: BasicFileAttributes?): FileVisitResult {
                            return FileVisitResult.CONTINUE
                        }

                        override fun visitFile(file: Path?, attrs: BasicFileAttributes?): FileVisitResult {
                            if (file != null && attrs != null) {
                                pathParcelableList.add(PathParcelable(file.pathString))
                            }
                            return FileVisitResult.CONTINUE
                        }

                        override fun visitFileFailed(file: Path?, exc: IOException?): FileVisitResult {
                            return FileVisitResult.CONTINUE
                        }

                        override fun postVisitDirectory(dir: Path?, exc: IOException?): FileVisitResult {
                            return FileVisitResult.CONTINUE
                        }
                    })
                    pathParcelableList
                },
                onException = {
                    listOf()
                }
            )
        )
    }

    /** All scan records are streamed to one unlinked file; Binder transports only its descriptor. */
    override fun scanFileTreeStrict(path: String): ParcelFileDescriptor =
        scanFileTreeStrictWithFilters(path, emptyArray(), emptyArray(), null)

    // This method deliberately avoids the scan lock so the application can poll during a long scan.
    override fun getSnapshotScanDiagnostics(): ParcelFileDescriptor = writeJsonResult(snapshotScanDiagnostics.snapshot())

    override fun scanFileTreeStrictWithFilters(
        path: String, prunedRelativeDirs: Array<String>?, excludedPatterns: Array<String>?,
        previous: ParcelFileDescriptor?,
    ): ParcelFileDescriptor = synchronized(scanLock) {
        snapshotScanDiagnostics.begin(path)
        val file = try {
            DiskSnapshotHashLookup.cleanAbandoned(context.cacheDir)
            context.cacheDir.listFiles { _, name -> name.startsWith("databackup-scan-result-") ||
                name.startsWith("databackup-scan-dirs-") || name.startsWith("databackup-scan-find-") }
                ?.forEach { it.delete() }
            File.createTempFile("databackup-scan-result-", ".tmp", context.cacheDir)
        } catch (failure: Throwable) {
            runCatching { previous?.close() }
            snapshotScanDiagnostics.finish(false, 0L, failure.stackTraceToString())
            throw failure
        }
        var descriptor: ParcelFileDescriptor? = null
        var output: CountingScanOutput? = null
        var index: CloseableSnapshotHashLookup? = null
        var scanner: SnapshotFileScanner? = null
        var ok = true
        var error: String? = null
        try {
            val activeOutput = CountingScanOutput(FileOutputStream(file))
            output = activeOutput
            descriptor = ParcelFileDescriptor.open(file, ParcelFileDescriptor.MODE_READ_ONLY)
            // The file remains accessible through these two FDs, including after Root death.
            // No result file is left behind if the caller dies, cancels, or closes its descriptor.
            check(file.delete()) { "Cannot unlink snapshot result: $file" }
            SnapshotScanStream.Writer(activeOutput).use { writer ->
                try {
                    packageQuiescence.assertAll()
                    val quiescenceBaseline = packageQuiescence.restartCounts()
                    index = previous?.let { incoming ->
                        snapshotScanDiagnostics.update("read-prior-index", force = true)
                        DiskSnapshotHashLookup.read(context.cacheDir,
                            ParcelFileDescriptor.AutoCloseInputStream(incoming)) { snapshotScanDiagnostics.index(it) }
                    }
                    val activeScanner = SnapshotFileScanner(index ?: SnapshotHashIndex.EMPTY, context.cacheDir) {
                        snapshotScanDiagnostics.progress(it, activeOutput.count)
                    }
                    scanner = activeScanner
                    val present = try {
                        Os.lstat(path)
                        true
                    } catch (failure: ErrnoException) {
                        if (failure.errno != OsConstants.ENOENT) throw failure
                        false
                    }
                    if (!present) {
                        ok = false
                        error = "SNAPSHOT_ROOT_MISSING"
                    } else activeScanner.scanTo(path, prunedRelativeDirs?.toList().orEmpty(), excludedPatterns?.toList().orEmpty()) { entry ->
                        val type = when (entry.type) {
                            SnapshotEntryParcelable.TYPE_FILE -> FileSnapshotChainUtil.EntryType.FILE
                            SnapshotEntryParcelable.TYPE_DIR -> FileSnapshotChainUtil.EntryType.DIR
                            SnapshotEntryParcelable.TYPE_SYMLINK -> FileSnapshotChainUtil.EntryType.SYMLINK
                            else -> kotlin.error("Unknown snapshot scan entry type: path=${entry.path} type=${entry.type}")
                        }
                        writer.entry(FileSnapshotChainUtil.SnapshotEntry(entry.path, type, entry.size, entry.mtime,
                            entry.mode, entry.uid, entry.gid, entry.symlinkTarget, entry.contentSha256,
                            entry.dev, entry.inode, entry.mtimeNanos))
                    }
                    packageQuiescence.assertAllNoRestartSince(quiescenceBaseline)
                } catch (failure: Throwable) {
                    ok = false
                    error = failure.stackTraceToString()
                    Log.e("SnapshotRoot", "Snapshot scan failed: root=$path", failure)
                } finally {
                    runCatching { index?.close() }
                    runCatching { previous?.close() }
                }
                snapshotScanDiagnostics.update("write-summary", visitedEntries = scanner?.visitedEntries ?: 0L,
                    emittedEntries = writer.entryCount, hashedBytes = scanner?.hashedBytes ?: 0L,
                    reusedFiles = scanner?.reusedFiles ?: 0, skippedSpecialFiles = scanner?.skippedSpecialFiles ?: 0,
                    outputBytes = activeOutput.count, error = error?.take(12 * 1024), force = true)
                writer.finish(ok, error, scanner?.hashedBytes ?: 0L, scanner?.reusedFiles ?: 0,
                    scanner?.skippedSpecialFiles ?: 0, scanner?.skippedSpecialExamples.orEmpty())
            }
            snapshotScanDiagnostics.finish(ok, activeOutput.count, error)
            requireNotNull(descriptor).also { descriptor = null }
        } catch (failure: Throwable) {
            snapshotScanDiagnostics.finish(false, output?.count ?: 0L, failure.stackTraceToString())
            throw failure
        } finally {
            runCatching { index?.close() }
            runCatching { output?.close() }
            runCatching { descriptor?.close() }
            runCatching { previous?.close() }
            file.delete()
        }
    }

    private class CountingScanOutput(private val output: OutputStream) : OutputStream() {
        var count = 0L
            private set
        override fun write(value: Int) { output.write(value); count++ }
        override fun write(bytes: ByteArray, offset: Int, length: Int) { output.write(bytes, offset, length); count += length }
        override fun flush() = output.flush()
        override fun close() = output.close()
    }

    /**
     * 批量恢复元数据。调用方按“文件/软链接 → 目录（深到浅）”分块传入，
     * 避免先把父目录改成不可遍历权限后无法处理子项。任何一项失败都立即返回 false。
     */
    override fun applySnapshotMetadata(entries: Array<SnapshotEntryParcelable>?): Boolean = synchronized(lock) {
        if (entries == null) return@synchronized false
        try {
            entries.forEach { entry ->
                if (!isValidAbsolutePath(entry.path) || normalizeAbsolutePath(entry.path) != File(entry.path).path) {
                    throw IOException("Invalid metadata path: ${entry.path}")
                }
                requireNoSymlinkParents(File(entry.path))
                val targetFile = File(entry.path)
                requireNoSymlinkParents(targetFile)
                val stat = Os.lstat(entry.path)
                val mode = stat.st_mode
                require(when (entry.type) {
                    SnapshotEntryParcelable.TYPE_DIR -> OsConstants.S_ISDIR(mode)
                    SnapshotEntryParcelable.TYPE_FILE -> OsConstants.S_ISREG(mode)
                    SnapshotEntryParcelable.TYPE_SYMLINK -> OsConstants.S_ISLNK(mode)
                    else -> false
                }) { "Snapshot metadata type mismatch: path=${entry.path} expectedType=${entry.type} actualMode=$mode target=${entry.symlinkTarget}" }
                require(entry.mode in 0..0xfff) { "Invalid metadata mode: path=${entry.path} actual=${entry.mode} expected=0..4095" }
                require(entry.mtime in PackageSnapshotTreeValidation.MIN_MTIME_SECONDS..PackageSnapshotTreeValidation.MAX_MTIME_SECONDS) {
                    "Invalid metadata mtime seconds: path=${entry.path} actual=${entry.mtime} expected=${PackageSnapshotTreeValidation.MIN_MTIME_SECONDS}..${PackageSnapshotTreeValidation.MAX_MTIME_SECONDS}"
                }
                val link = entry.type == SnapshotEntryParcelable.TYPE_SYMLINK
                if (link) {
                    if (entry.symlinkTarget != null) {
                        val actualTarget = Os.readlink(entry.path)
                        require(actualTarget == entry.symlinkTarget) {
                            "Snapshot metadata link mismatch: path=${entry.path} expectedTarget=${entry.symlinkTarget} actualTarget=$actualTarget"
                        }
                    }
                    if (entry.uid >= 0 && entry.gid >= 0) {
                        Os.lchown(entry.path, entry.uid, entry.gid)
                    }
                    applyFileMtime(entry.path, entry.mtime, symlink = true)
                } else {
                    val openFlags = OsConstants.O_RDONLY or OsConstants.O_NOFOLLOW or OsConstants.O_NONBLOCK
                    val fd = Os.open(entry.path, openFlags, 0)
                    try {
                        val fstat = Os.fstat(fd)
                        require(fstat.st_dev == stat.st_dev && fstat.st_ino == stat.st_ino) {
                            "Snapshot metadata identity changed during open: path=${entry.path}"
                        }
                        if (entry.type == SnapshotEntryParcelable.TYPE_DIR) {
                            require(OsConstants.S_ISDIR(fstat.st_mode)) { "Expected directory fd: path=${entry.path}" }
                        } else {
                            require(OsConstants.S_ISREG(fstat.st_mode)) { "Expected regular file fd: path=${entry.path}" }
                        }
                        if (entry.uid >= 0 && entry.gid >= 0) {
                            Os.fchown(fd, entry.uid, entry.gid)
                        }
                        if (entry.mode >= 0) {
                            Os.fchmod(fd, entry.mode and 0xFFF)
                        }
                    } finally {
                        runCatching { Os.close(fd) }
                    }
                    // Re-verify identity before applying mtime to narrow TOCTOU window.
                    val postStat = Os.lstat(entry.path)
                    require(postStat.st_dev == stat.st_dev && postStat.st_ino == stat.st_ino) {
                        "Snapshot metadata identity changed before mtime: path=${entry.path}"
                    }
                    // File.setLastModified rejects negative values; touch accepts POSIX pre-epoch seconds.
                    if (entry.mtime < 0L || !targetFile.setLastModified(entry.mtime * 1000L)) {
                        applyFileMtime(entry.path, entry.mtime, symlink = false)
                    }
                }
            }
            true
        } catch (failure: Throwable) {
            Log.e("SnapshotRoot", "Snapshot metadata restore failed", failure)
            false
        }
    }

    /** Inspect parents from root to leaf using lstat, so no restored link can redirect a write. */
    private fun requireNoSymlinkParents(path: File) {
        val parent = path.absoluteFile.parentFile ?: throw IOException("Snapshot path has no parent: ${path.path}")
        var current = File("/")
        parent.path.split('/').filter { it.isNotEmpty() }.forEach { component ->
            require(component != "." && component != "..") { "Invalid snapshot parent component: path=${path.path} component=$component" }
            current = File(current, component)
            val mode = Os.lstat(current.path).st_mode
            require(OsConstants.S_ISDIR(mode)) {
                "Snapshot write parent is not a directory: path=${path.path} parent=${current.path} actualMode=$mode symlink=${OsConstants.S_ISLNK(mode)}"
            }
        }
    }

    private fun snapshotStagePath(tree: File, relative: String): File {
        require(FileSnapshotChainUtil.isSafeRelativePath(relative)) { "Invalid snapshot stage path: path=$relative" }
        val root = tree.absoluteFile
        require(root == root.canonicalFile && OsConstants.S_ISDIR(Os.lstat(root.path).st_mode)) {
            "Invalid snapshot stage tree: path=${root.path} canonical=${root.canonicalPath}"
        }
        return File(root, relative).also { requireNoSymlinkParents(it) }
    }

    /** Legacy manifests may omit parents; they are structural directories, never invented entries. */
    private fun prepareSnapshotParents(
        tree: File, entries: List<FileSnapshotChainUtil.SnapshotEntry>, uid: Int, gid: Int,
    ): Set<String> {
        require(tree.absoluteFile == tree.canonicalFile && OsConstants.S_ISDIR(Os.lstat(tree.path).st_mode)) {
            "Invalid snapshot parent preparation tree: path=${tree.path}"
        }
        // Restore already holds the manifest list. These path-only sets cost O(directory count)
        // and are never used by the streaming scan or normal backup pipeline.
        val explicit = entries.asSequence().filter { it.type == FileSnapshotChainUtil.EntryType.DIR }
            .mapTo(HashSet()) { it.path }
        val implicit = linkedSetOf<String>()
        for (entry in entries) {
            var parent = tree
            var relative = ""
            val components = entry.path.split('/')
            for (component in components.dropLast(1)) {
                relative = if (relative.isEmpty()) component else "$relative/$component"
                parent = File(parent, component)
                var stat = try { Os.lstat(parent.path) } catch (failure: ErrnoException) {
                    if (failure.errno != OsConstants.ENOENT) throw failure
                    null
                }
                if (stat == null) {
                    try { Os.mkdir(parent.path, 0x1c0) } catch (failure: ErrnoException) {
                        if (failure.errno != OsConstants.EEXIST) throw failure
                    }
                    stat = Os.lstat(parent.path)
                }
                require(OsConstants.S_ISDIR(stat.st_mode)) {
                    "Snapshot parent is not a directory: path=${entry.path} parent=$relative actualMode=${stat.st_mode} symlink=${OsConstants.S_ISLNK(stat.st_mode)}"
                }
                if (relative !in explicit && implicit.add(relative)) {
                    // Includes directories that TAR already created. This is an explicit local
                    // policy for unknown metadata, not a claim about the original directory.
                    Os.chmod(parent.path, 0x1c0)
                    Os.chown(parent.path, uid, gid)
                }
            }
        }
        if (implicit.isNotEmpty()) Log.w("SnapshotRoot", "Snapshot implicit directories: count=${implicit.size} " +
            "examples=${implicit.take(5)} metadata=unknown modePolicy=0700 ownerPolicy=target-package uid=$uid gid=$gid mtimePolicy=not-restored")
        return implicit
    }

    private fun isValidAbsolutePath(path: String): Boolean =
        path.isNotBlank() && path.startsWith('/') && '\u0000' !in path

    private fun normalizeAbsolutePath(path: String): String? {
        if (!isValidAbsolutePath(path)) return null
        val parts = ArrayDeque<String>()
        path.split('/').forEach { part ->
            when (part) {
                "", "." -> Unit
                ".." -> if (parts.isNotEmpty()) parts.removeLast()
                else -> parts.addLast(part)
            }
        }
        return "/" + parts.joinToString("/")
    }

    private fun mkdirsStrictInternal(path: String): Boolean {
        val normalized = normalizeAbsolutePath(path) ?: return false
        fun ensureDirectory(target: String): Boolean {
            if (target == "/") return true
            try {
                val stat = Os.lstat(target)
                return OsConstants.S_ISDIR(stat.st_mode)
            } catch (e: ErrnoException) {
                if (e.errno != OsConstants.ENOENT) return false
            }
            val parent = File(target).parent ?: return false
            if (!ensureDirectory(parent)) return false
            try {
                Os.mkdir(target, 0x1ED)
            } catch (e: ErrnoException) {
                if (e.errno != OsConstants.EEXIST) return false
            }
            return runCatching {
                val stat = Os.lstat(target)
                OsConstants.S_ISDIR(stat.st_mode)
            }.getOrDefault(false)
        }
        return runCatching { ensureDirectory(normalized) }.getOrDefault(false)
    }

    override fun mkdirsStrict(path: String): Boolean = synchronized(lock) {
        mkdirsStrictInternal(path)
    }

    override fun movePathStrict(src: String, dst: String): Boolean = synchronized(lock) {
        if (!isValidAbsolutePath(src) || !isValidAbsolutePath(dst)) return@synchronized false
        val source = File(src).path
        val target = File(dst).path
        if (source == "/" || target == "/") return@synchronized false
        try {
            Os.lstat(source)
            val parent = File(target).parent ?: return@synchronized false
            if (!OsConstants.S_ISDIR(Os.lstat(parent).st_mode)) return@synchronized false
            val targetExists = try {
                Os.lstat(target)
                true
            } catch (e: ErrnoException) {
                if (e.errno != OsConstants.ENOENT) return@synchronized false
                false
            }
            if (targetExists) return@synchronized false
            Os.rename(source, target)
            true
        } catch (_: Throwable) {
            false
        }
    }

    private fun deletePathStrictInternal(path: String): Boolean {
        if (!isValidAbsolutePath(path)) return false
        val file = File(path)
        if (file.path == "/") return false
        val stat = try {
            Os.lstat(file.path)
        } catch (e: ErrnoException) {
            return e.errno == OsConstants.ENOENT
        } catch (_: Throwable) {
            return false
        }
        return try {
            if (OsConstants.S_ISDIR(stat.st_mode)) {
                // Pin directory with O_NOFOLLOW and verify (dev, ino, S_ISDIR) to prevent symlink swap TOCTOU.
                val dirFd = Os.open(file.path, OsConstants.O_RDONLY or OsConstants.O_NOFOLLOW, 0)
                val children = try {
                    val fstat = Os.fstat(dirFd)
                    if (!OsConstants.S_ISDIR(fstat.st_mode) || fstat.st_dev != stat.st_dev || fstat.st_ino != stat.st_ino) {
                        return false
                    }
                    file.list() ?: return false
                } finally {
                    runCatching { Os.close(dirFd) }
                }
                for (name in children) {
                    if (name == "." || name == "..") continue
                    // Re-verify parent directory identity before recursing into each child.
                    val checkStat = Os.lstat(file.path)
                    if (!OsConstants.S_ISDIR(checkStat.st_mode) || checkStat.st_dev != stat.st_dev || checkStat.st_ino != stat.st_ino) {
                        return false
                    }
                    if (!deletePathStrictInternal(File(file, name).path)) return false
                }
            }
            Os.remove(file.path)
            true
        } catch (e: ErrnoException) {
            e.errno == OsConstants.ENOENT
        } catch (_: Throwable) {
            false
        }
    }

    override fun deletePathStrict(path: String): Boolean = synchronized(lock) {
        deletePathStrictInternal(path)
    }

    private fun validStage(stage: File): Boolean =
        stage.name.matches(Regex("[.]databackup-[a-f0-9-]{36}")) && stage.canonicalFile == File(stage.parentFile!!.canonicalFile, stage.name) &&
            stage.isAbsolute && stage.isDirectory && Os.lstat(stage.path).st_uid == 0

    override fun createSnapshotStage(stage: String): Boolean = synchronized(lock) {
        runCatching {
            val dir = File(stage)
            require(dir.name.matches(Regex("[.]databackup-[a-f0-9-]{36}")) && dir.isAbsolute)
            require(dir.canonicalFile == File(dir.parentFile!!.canonicalFile, dir.name))
            Os.mkdir(stage, 0x1c0)
            Os.mkdir("$stage/new", 0x1c0)
            true
        }.getOrDefault(false)
    }

    override fun extractSnapshotStream(
        input: ParcelFileDescriptor, plan: ParcelFileDescriptor, stage: String, compressionType: String,
    ): Boolean {
        return try {
        ParcelFileDescriptor.AutoCloseInputStream(input).use { source ->
            ParcelFileDescriptor.AutoCloseInputStream(plan).use { expected ->
                // Empty stage is read-only verification before upload. The decoder forbids writes in that mode.
                val tree = if (stage.isEmpty()) null else {
                    require(validStage(File(stage))) { "Invalid snapshot extraction stage: path=$stage" }
                    File(File(stage).canonicalFile, "new").also {
                        require(it.isDirectory && it.absoluteFile == it.canonicalFile) {
                            "Invalid snapshot extraction tree: path=${it.path} canonical=${it.canonicalPath}"
                        }
                    }
                }
                when (compressionType) {
                    "TAR" -> SnapshotTar.extract(source, expected, tree)
                    "ZSTD" -> SnapshotDecompressor.decompress(File(context.filesDir, "bin/zstd"), source) { SnapshotTar.extract(it, expected, tree) }
                    "LZ4" -> {
                        val lz4Bin = File(context.filesDir, "bin/lz4")
                        val decompressor = if (lz4Bin.isFile && lz4Bin.canExecute()) lz4Bin else File(context.filesDir, "bin/zstd")
                        SnapshotDecompressor.decompress(decompressor, source) { SnapshotTar.extract(it, expected, tree) }
                    }
                    else -> error("Unsupported snapshot compression: actual=$compressionType")
                }
                true
            }
        }
        } catch (failure: Throwable) {
            Log.e("SnapshotRoot", "Snapshot extraction failed: stage=$stage compression=$compressionType", failure)
            throw failure
        }
    }

    override fun verifySnapshotArchive(
        input: ParcelFileDescriptor, plan: ParcelFileDescriptor, compressionType: String,
    ): ParcelFileDescriptor {
        return try {
            val result = ParcelFileDescriptor.AutoCloseInputStream(input).use { source ->
                ParcelFileDescriptor.AutoCloseInputStream(plan).use { expected ->
                    packageQuiescence.assertAll()
                    when (compressionType) {
                        "TAR" -> SnapshotTar.verifySortedPlan(source, expected)
                        "ZSTD", "LZ4" -> {
                            var verified: SnapshotTar.VerificationResult? = null
                            SnapshotDecompressor.decompress(File(context.filesDir, "bin/zstd"), source) {
                                verified = SnapshotTar.verifySortedPlan(it, expected)
                            }
                            // Only publish after complete decompression and a successful process exit.
                            checkNotNull(verified) { "Snapshot verification produced no result: compression=$compressionType" }
                        }
                        else -> error("Unsupported snapshot verification compression: actual=$compressionType")
                    }
                }
            }
            packageQuiescence.assertAll()
            writeJsonResult(result)
        } catch (failure: Throwable) {
            Log.e("SnapshotRoot", "Snapshot archive verification failed: compression=$compressionType", failure)
            throw IllegalStateException("Snapshot archive verification failed: compression=$compressionType\n${failure.stackTraceToString()}", failure)
        }
    }

    private data class PendingSnapshotInstall(
        val publication: SnapshotInstaller.Pending,
        val previousDirectories: List<SnapshotEntryParcelable>,
        var publicationRolledBack: Boolean = false,
    )
    private val pendingInstalls = mutableMapOf<String, PendingSnapshotInstall>()

    private fun lstatExists(file: File): Boolean = try {
        Os.lstat(file.path)
        true
    } catch (failure: ErrnoException) {
        if (failure.errno == OsConstants.ENOENT || failure.errno == OsConstants.ENOTDIR) false else throw failure
    }

    private fun restoreJournalDirectories(stage: String, dirs: List<SnapshotInstaller.DirectoryMetadata>) {
        dirs.map {
            SnapshotEntryParcelable(it.path, SnapshotEntryParcelable.TYPE_DIR, it.size, it.mtime, it.mode, it.uid, it.gid)
        }.chunked(128).forEach {
            check(applySnapshotMetadata(it.toTypedArray())) {
                "Original directory metadata rollback failed: stage=$stage"
            }
        }
    }

    private fun recoverPendingJournalsForTarget(target: File, excludeStage: File) {
        val parent = target.parentFile ?: return
        val candidates = parent.listFiles() ?: return
        val targetPath = target.path
        val targetCanonical = target.canonicalPath
        val excludeCanonical = excludeStage.canonicalPath
        for (candidate in candidates) {
            if (!validStage(candidate)) continue
            if (candidate.canonicalPath == excludeCanonical) continue
            val journalFile = File(candidate, SnapshotInstaller.JOURNAL_FILE_NAME)
            if (!journalFile.isFile) continue
            val data = try {
                SnapshotInstaller.readJournal(journalFile)
            } catch (failure: Throwable) {
                Log.e("SnapshotRoot", "Corrupt snapshot journal left intact for diagnosis: ${journalFile.path}", failure)
                throw IOException("Corrupt snapshot journal blocks restore: ${journalFile.path}", failure)
            }
            if (data.target != targetPath && data.target != targetCanonical) continue
            if (data.state == SnapshotInstaller.JournalState.PUBLISHING || data.state == SnapshotInstaller.JournalState.PUBLISHED) {
                Log.w("SnapshotRoot", "Recovering unfinished snapshot journal (${data.state}) for $targetPath from ${candidate.path}")
                SnapshotInstaller.rollbackFromJournal(
                    journalFile = journalFile,
                    exists = ::lstatExists,
                    rename = { from, to -> Os.rename(from.path, to.path) },
                    restoreDirectories = { dirs -> restoreJournalDirectories(candidate.path, dirs) },
                )
            }
            deletePathStrictInternal(candidate.path)
        }
    }

    override fun finishSnapshotInstall(stage: String, commit: Boolean): Boolean = synchronized(installLock) {
        val pending = pendingInstalls[stage]
        if (pending != null) {
            if (!commit) {
                try {
                    if (!pending.publicationRolledBack) {
                        pending.publication.rollback()
                        pending.publicationRolledBack = true
                    }
                    pending.previousDirectories.chunked(128).forEach { check(applySnapshotMetadata(it.toTypedArray())) {
                        "Original directory metadata rollback failed: stage=$stage"
                    } }
                    pending.publication.markRolledBack()
                } catch (failure: Throwable) {
                    Log.e("SnapshotRoot", "Snapshot rollback incomplete; originals retained: stage=$stage", failure)
                    throw IOException("Snapshot rollback incomplete; originals retained: stage=$stage", failure)
                }
            } else {
                pending.publication.markCommitted()
            }
            pendingInstalls.remove(stage)
            return@synchronized true
        }
        // RootService may have restarted between installSnapshotTree and finishSnapshotInstall.
        // Fall back to the on-disk WAL journal in stage.
        val journalFile = File(stage, SnapshotInstaller.JOURNAL_FILE_NAME)
        if (!journalFile.isFile) return@synchronized false
        val data = SnapshotInstaller.readJournal(journalFile)
        return@synchronized if (commit) {
            when (data.state) {
                SnapshotInstaller.JournalState.PUBLISHED -> {
                    SnapshotInstaller.appendJournalState(journalFile, SnapshotInstaller.JournalState.COMMITTED)
                    true
                }
                SnapshotInstaller.JournalState.COMMITTED -> true
                SnapshotInstaller.JournalState.PUBLISHING,
                SnapshotInstaller.JournalState.ROLLED_BACK -> false
            }
        } else {
            when (data.state) {
                SnapshotInstaller.JournalState.ROLLED_BACK -> true
                SnapshotInstaller.JournalState.COMMITTED -> false
                SnapshotInstaller.JournalState.PUBLISHING,
                SnapshotInstaller.JournalState.PUBLISHED -> {
                    try {
                        SnapshotInstaller.rollbackFromJournal(
                            journalFile = journalFile,
                            exists = ::lstatExists,
                            rename = { from, to -> Os.rename(from.path, to.path) },
                            restoreDirectories = { dirs -> restoreJournalDirectories(stage, dirs) },
                        )
                        true
                    } catch (failure: Throwable) {
                        Log.e("SnapshotRoot", "Snapshot journal rollback incomplete; originals retained: stage=$stage", failure)
                        throw IOException("Snapshot rollback incomplete; originals retained: stage=$stage", failure)
                    }
                }
            }
        }
    }

    override fun installSnapshotTree(
        stage: String, dst: String, manifest: ParcelFileDescriptor, clean: Boolean,
        protectedNames: Array<String>, uid: Int, gid: Int,
    ): Boolean = synchronized(installLock) {
        try {
            installSnapshotTreeInternal(stage, dst, manifest, clean, protectedNames, uid, gid)
        } catch (failure: Throwable) {
            Log.e("SnapshotRoot", "Snapshot install failed: stage=$stage destination=$dst", failure)
            throw failure
        }
    }

    private fun installSnapshotTreeInternal(
        stage: String, dst: String, manifest: ParcelFileDescriptor, clean: Boolean,
        protectedNames: Array<String>, uid: Int, gid: Int,
    ): Boolean {
        // This local descriptor is written by the app. Inspect its schema with a bounded-memory
        // stream, then rewind for the strict parser. A v2 representation is never made into v1.
        val schema = ParcelFileDescriptor.dup(manifest.fileDescriptor).use { copy ->
            ParcelFileDescriptor.AutoCloseInputStream(copy).bufferedReader().use { reader ->
                JsonReader(reader).apply { isLenient = false }.use { json ->
                    json.beginObject()
                    var version: Int? = null
                    while (json.hasNext() && version == null) {
                        if (json.nextName() == "schemaVersion") version = json.nextInt() else json.skipValue()
                    }
                    requireNotNull(version) { "Missing install manifest schema" }
                }
            }
        }
        Os.lseek(manifest.fileDescriptor, 0, OsConstants.SEEK_SET)
        val (archivePrefix, entries) = ParcelFileDescriptor.AutoCloseInputStream(manifest).bufferedReader().use {
            when (schema) {
                FileSnapshotChainUtil.SCHEMA_VERSION -> requireNotNull(FileSnapshotChainUtil.readManifest(it)) { "Invalid v1 install manifest: stage=$stage" }.let { snapshot ->
                    snapshot.archivePrefix to snapshot.entries
                }
                PackageLogicalSnapshot.SCHEMA_VERSION -> requireNotNull(PackageLogicalSnapshot.readManifest(it)) { "Invalid v2 install manifest: stage=$stage" }.let { snapshot ->
                    snapshot.archivePrefix to snapshot.entries
                }
                else -> error("Unsupported install manifest schema: $schema")
            }
        }
        // Validate before any filesystem write, including legacy v1 manifests with absolute links.
        PackageSnapshotTreeValidation.validate(entries)
        val dir = File(stage)
        val target = File(dst)
        require(validStage(dir) && dir.parentFile == target.parentFile && target.name == archivePrefix) {
            "Invalid snapshot install paths: stage=$stage destination=$dst archivePrefix=$archivePrefix"
        }
        require(target.canonicalFile == File(target.parentFile!!.canonicalFile, target.name) && uid > 0 && gid >= 0) {
            "Invalid snapshot install destination or ownership: destination=$dst canonical=${target.canonicalPath} uid=$uid gid=$gid"
        }
        recoverPendingJournalsForTarget(target, dir)
        val tree = File(dir.canonicalFile, "new")
        val implicitDirectories = prepareSnapshotParents(tree, entries, uid, gid)
        // This is a root-private tree of verified regular files. Create directories before links.
        entries.filter { it.type == FileSnapshotChainUtil.EntryType.DIR }.sortedBy { it.path.count { c -> c == '/' } }.forEach {
            val path = snapshotStagePath(tree, it.path)
            try {
                Os.mkdir(path.path, 0x1c0)
            } catch (failure: ErrnoException) {
                if (failure.errno != OsConstants.EEXIST) throw failure
            }
            val mode = Os.lstat(path.path).st_mode
            check(OsConstants.S_ISDIR(mode)) { "Snapshot directory type mismatch: path=${it.path} stagePath=${path.path} actualMode=$mode" }
        }
        entries.filter { it.type == FileSnapshotChainUtil.EntryType.SYMLINK }.forEach {
            val path = snapshotStagePath(tree, it.path)
            Os.symlink(requireNotNull(it.symlinkTarget) { "Missing snapshot link target: path=${it.path} target=${it.symlinkTarget}" }, path.path)
        }
        // Files first, then deepest directories, so child creation cannot disturb restored mtimes.
        val ordered = entries.sortedByDescending { it.path.count { c -> c == '/' } }
        ordered.asSequence().map {
            val type = when (it.type) {
                FileSnapshotChainUtil.EntryType.FILE -> SnapshotEntryParcelable.TYPE_FILE
                FileSnapshotChainUtil.EntryType.DIR -> SnapshotEntryParcelable.TYPE_DIR
                FileSnapshotChainUtil.EntryType.SYMLINK -> SnapshotEntryParcelable.TYPE_SYMLINK
            }
            SnapshotEntryParcelable(File(tree, it.path).path, type, it.size, it.mtime, it.mode and 0xfff, uid, gid, it.symlinkTarget, it.contentSha256)
        }.chunked(128).forEach { check(applySnapshotMetadata(it.toTypedArray())) { "Metadata restore failed: stage=$stage paths=${it.map { entry -> entry.path }.take(5)}" } }

        if (!target.exists()) {
            Os.mkdir(dst, 0x1c0)
            Os.chown(dst, uid, gid)
        }
        require(OsConstants.S_ISDIR(Os.lstat(dst).st_mode)) { "Snapshot destination is not a directory: path=$dst" }
        val old = File(dir, "old")
        check(old.mkdir()) { "Failed to create snapshot rollback directory: path=${old.path}" }
        val directoryEntries = entries.filter { it.type == FileSnapshotChainUtil.EntryType.DIR }
            .sortedByDescending { it.path.count { c -> c == '/' } }
        // A non-clean merge retains destination directory inodes. Keep their original metadata
        // so a failure after publication can restore those directories as well as renamed files.
        fun previousDirectory(relative: String): SnapshotEntryParcelable? {
            val path = File(target.canonicalFile, relative)
            if (path.parentFile!!.canonicalFile != path.parentFile!!.absoluteFile) return null
            val stat = try { Os.lstat(path.path) } catch (failure: ErrnoException) {
                if (failure.errno == OsConstants.ENOENT || failure.errno == OsConstants.ENOTDIR) return null
                throw failure
            }
            if (!OsConstants.S_ISDIR(stat.st_mode)) return null
            return SnapshotEntryParcelable(path.path, SnapshotEntryParcelable.TYPE_DIR, stat.st_size, stat.st_mtime,
                stat.st_mode and 0xfff, stat.st_uid, stat.st_gid)
        }
        val previousImplicitDirectories = if (clean) emptyList() else implicitDirectories.mapNotNull(::previousDirectory)
        val previousDirectories = if (clean) emptyList() else
            directoryEntries.mapNotNull { previousDirectory(it.path) } + previousImplicitDirectories
        val journalFile = File(dir.canonicalFile, SnapshotInstaller.JOURNAL_FILE_NAME)
        val pending = try {
            SnapshotInstaller.publish(tree, target, old, clean, protectedNames.toSet(),
                isDirectory = { OsConstants.S_ISDIR(Os.lstat(it.path).st_mode) },
                rename = { from, to -> Os.rename(from.path, to.path) },
                exists = ::lstatExists,
                journalFile = journalFile,
                previousDirectories = previousDirectories.map {
                    SnapshotInstaller.DirectoryMetadata(it.path, it.size, it.mtime, it.mode, it.uid, it.gid)
                },
            )
        } catch (failure: Throwable) {
            // SnapshotInstaller has attempted its rename undo. A dirty merge also changes
            // existing directory mtimes; restore their actual metadata on this failure path.
            try {
                previousDirectories.chunked(128).forEach { check(applySnapshotMetadata(it.toTypedArray())) {
                    "Original directory metadata restore after publication failure failed: stage=$stage"
                } }
            } catch (metadataFailure: Throwable) {
                failure.addSuppressed(metadataFailure)
                throw IOException("Snapshot publication failed; metadata recovery incomplete, originals retained: stage=$stage", failure)
            }
            throw failure
        }
        val pendingState = PendingSnapshotInstall(pending, previousDirectories)
        pendingInstalls[stage] = pendingState
        try {
            // Android filesystems may update a directory's mtime when publishing it. Apply the
            // final directory metadata at the destination, deepest first, after all renames.
            directoryEntries.map { entry -> SnapshotEntryParcelable(File(target.canonicalFile, entry.path).path,
                SnapshotEntryParcelable.TYPE_DIR, entry.size, entry.mtime, entry.mode, uid, gid)
            }.chunked(128).forEach { check(applySnapshotMetadata(it.toTypedArray())) {
                "Post-publication directory metadata restore failed: stage=$stage paths=${it.map { entry -> entry.path }.take(5)}"
            } }
            // A dirty merge keeps these directory inodes. With no saved metadata, preserve the
            // destination's actual pre-restore values instead of inventing original values.
            previousImplicitDirectories.sortedByDescending { it.path.count { c -> c == '/' } }
                .chunked(128).forEach { check(applySnapshotMetadata(it.toTypedArray())) {
                    "Existing implicit directory metadata preservation failed: stage=$stage paths=${it.map { entry -> entry.path }.take(5)}"
                } }
        } catch (failure: Throwable) {
            try {
                pending.rollback()
                pendingState.publicationRolledBack = true
                previousDirectories.chunked(128).forEach { check(applySnapshotMetadata(it.toTypedArray())) {
                    "Original directory metadata rollback failed: stage=$stage"
                } }
                pending.markRolledBack()
                pendingInstalls.remove(stage)
            } catch (rollback: Throwable) {
                failure.addSuppressed(rollback)
                // Leave the registered pending install and old directory intact for diagnosis.
                throw IOException("Post-publication metadata failed; rollback incomplete, originals retained: stage=$stage", failure)
            }
            throw failure
        }
        return true
    }

    private fun applyFileMtime(path: String, epochSeconds: Long, symlink: Boolean) {
        val command = if (symlink) {
            listOf("/system/bin/touch", "-h", "-d", "@$epochSeconds", path)
        } else {
            listOf("/system/bin/touch", "-d", "@$epochSeconds", path)
        }
        val process = ProcessBuilder(command).redirectErrorStream(true).start()
        val output = process.inputStream.bufferedReader().use { it.readText() }
        val exitCode = process.waitFor()
        if (exitCode != 0) {
            throw IOException("Failed to restore mtime for $path (exit=$exitCode): ${output.take(200)}")
        }
    }
    override fun getPackageArchiveInfo(path: String): PackageInfo? = synchronized(lock) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            systemContext.packageManager.getPackageArchiveInfo(path, PackageInfoFlags.of(PackageManager.GET_ACTIVITIES.toLong()))?.apply {
                applicationInfo?.sourceDir = path
                applicationInfo?.publicSourceDir = path
            }
        } else {
            systemContext.packageManager.getPackageArchiveInfo(path, PackageManager.GET_ACTIVITIES)?.apply {
                applicationInfo?.sourceDir = path
                applicationInfo?.publicSourceDir = path
            }
        }
    }

    override fun getPackageSsaidAsUser(packageName: String, uid: Int, userId: Int): String? =
        synchronized(lock) { getSsaidUtil(userId).getSsaid(packageName, uid) }

    override fun setPackageSsaidAsUser(packageName: String, uid: Int, userId: Int, ssaid: String) {
        synchronized(lock) { getSsaidUtil(userId).setSsaid(packageName, uid, ssaid) }
    }

    override fun randomizeGaid(): Boolean = synchronized(lock) {
        runCatching {
            // 删除 GMS 的广告 ID 配置文件，GMS 下次访问时会自动重新生成新的 GAID
            ShellUtils.fastCmd("rm -f /data/data/com.google.android.gms/shared_prefs/adid_settings.xml")
            // 删除 GSF 的 Android ID 配置文件，GSF 下次访问时会自动重新生成新的 GSF ID
            ShellUtils.fastCmd("rm -f /data/data/com.google.android.gsf/shared_prefs/google_services.xml")
            true
        }.getOrElse { false }
    }

    override fun setDisplayPowerMode(mode: Int) {
        synchronized(lock) {
            val physicalDisplayIds: LongArray = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
                DisplayControl.getPhysicalDisplayIds()
            } else if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                SurfaceControlHidden.getPhysicalDisplayIds()
            } else {
                LongArray(1) { 0L }
            }
            physicalDisplayIds.forEach { id ->
                val token = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
                    DisplayControl.getPhysicalDisplayToken(id)
                } else if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                    SurfaceControlHidden.getPhysicalDisplayToken(id)
                } else {
                    SurfaceControlHidden.getBuiltInDisplay(id.toInt())
                }
                SurfaceControlHidden.setDisplayPowerMode(token, mode)
            }
        }
    }

    override fun getScreenOffTimeout(): Int = synchronized(lock) {
        ShellUtils.fastCmd("settings get system screen_off_timeout").toIntOrNull() ?: DEFAULT_IDLE_TIMEOUT
    }

    override fun setScreenOffTimeout(timeout: Int): Unit = synchronized(lock) {
        ShellUtils.fastCmd("settings put system screen_off_timeout $timeout")
    }

    override fun forceStopPackageAsUser(packageName: String, userId: Int) = synchronized(lock) {
        activityManager.forceStopPackageAsUser(packageName, userId)
    }

    override fun beginPackageQuiescence(packageName: String, userId: Int, owner: IBinder): ParcelFileDescriptor =
        quiescenceResult("begin package=$packageName user=$userId", onWriteFailure = { value ->
            (value as? PackageBackupQuiescenceReport)?.let { packageQuiescence.finish(it.token) }
        }) { packageQuiescence.start(packageName, userId, owner) }

    override fun assertPackageQuiescence(packageName: String, userId: Int): ParcelFileDescriptor =
        quiescenceResult("assert package=$packageName user=$userId") { packageQuiescence.assert(packageName, userId) }

    override fun finishPackageQuiescence(token: String): ParcelFileDescriptor =
        quiescenceResult("finish token=$token") { packageQuiescence.finish(token) }

    private fun quiescenceResult(
        operation: String, onWriteFailure: (Any?) -> Unit = {}, block: () -> Any?,
    ): ParcelFileDescriptor = try {
        val result = block()
        try { writeJsonResult(result) } catch (failure: Throwable) {
            runCatching { onWriteFailure(result) }.onFailure { Log.e("SnapshotRoot", "Backup process guard result cleanup failed: $operation", it) }
            throw failure
        }
    } catch (failure: Throwable) {
        Log.e("SnapshotRoot", "Backup process guard failed: $operation", failure)
        throw IllegalStateException("Backup process guard failed: $operation\n${failure.stackTraceToString()}", failure)
    }

    override fun setApplicationEnabledSetting(packageName: String, newState: Int, flags: Int, userId: Int, callingPackage: String?) = synchronized(lock) {
        packageManagerService.setApplicationEnabledSetting(packageName, newState, flags, userId, callingPackage)
    }

    override fun getApplicationEnabledSetting(packageName: String, userId: Int): Int = synchronized(lock) {
        packageManagerService.getApplicationEnabledSetting(packageName, userId)
    }

    override fun getPermissions(packageInfo: PackageInfo): List<PackagePermission> = synchronized(lock) {
        val permissions = mutableListOf<PackagePermission>()
        val uid = packageInfo.applicationInfo?.uid ?: -1
        val packageName = packageInfo.packageName
        val requestedPermissions = packageInfo.requestedPermissions?.toList() ?: listOf()
        val requestedPermissionsFlags = packageInfo.requestedPermissionsFlags?.toList() ?: listOf()
        val ops = runCatching {
            appOpsManager.getOpsForPackage(uid, packageName, null).getOrNull(0)?.ops?.associate {
                it.op to it.mode
            }
        }.getOrNull()
        requestedPermissions.forEachIndexed { i, name ->
            runCatching {
                val permissionInfo = getCachedPermissionInfo(name) ?: return@runCatching
                val protection = PermissionInfoCompat.getProtection(permissionInfo)
                val protectionFlags = PermissionInfoCompat.getProtectionFlags(permissionInfo)
                val isGranted = (requestedPermissionsFlags[i] and PackageInfo.REQUESTED_PERMISSION_GRANTED) != 0
                val op = getCachedOpCode(name)
                val mode = ops?.get(op) ?: AppOpsManager.MODE_IGNORED
                if ((op != AppOpsManagerHidden.OP_NONE)
                    || (protection == PermissionInfo.PROTECTION_DANGEROUS || (protectionFlags and PermissionInfo.PROTECTION_FLAG_DEVELOPMENT) != 0)
                ) {
                    permissions.add(PackagePermission(name, isGranted, op, mode))
                }
            }
        }
        permissions
    }

    override fun setOpsMode(code: Int, uid: Int, packageName: String?, mode: Int) = synchronized(lock) {
        appOpsManager.setMode(code, uid, packageName, mode)
    }

    override fun calculateMD5(src: String): String = synchronized(lock) { HashUtil.calculateMD5(src) }
}
