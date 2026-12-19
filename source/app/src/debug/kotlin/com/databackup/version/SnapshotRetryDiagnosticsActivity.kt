package com.databackup.version

import android.content.pm.ApplicationInfo
import android.os.Bundle
import android.os.ParcelFileDescriptor
import android.os.Process
import android.os.SystemClock
import android.widget.TextView
import androidx.appcompat.app.AppCompatActivity
import androidx.lifecycle.lifecycleScope
import com.xayah.core.model.DataType
import com.xayah.core.rootservice.parcelables.SnapshotEntryParcelable
import com.xayah.core.rootservice.service.RemoteRootService
import com.xayah.core.service.util.PackageSnapshotPacking
import com.xayah.core.service.util.PackageSnapshotReplay
import com.xayah.core.service.util.PackageSnapshotStableRetry
import com.xayah.core.util.FileSnapshotChainUtil as Chain
import com.xayah.core.util.PackageLogicalSnapshot as Logical
import com.xayah.core.util.PackageSnapshotTreeValidation
import com.xayah.core.util.PackageBackupQuiescenceReport
import com.xayah.core.util.SnapshotCommitCoordinator
import com.xayah.core.util.SnapshotRemoteStore
import com.xayah.core.util.SnapshotTar
import com.xayah.core.util.command.BaseUtil
import dagger.hilt.android.AndroidEntryPoint
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.json.JSONArray
import org.json.JSONObject
import java.io.File
import java.util.UUID
import javax.inject.Inject

/** Fixed app-private retry fixtures and one explicitly selected, fixed user-999 process guard test. */
@AndroidEntryPoint
class SnapshotRetryDiagnosticsActivity : AppCompatActivity() {
    @Inject lateinit var root: RemoteRootService

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        val view = TextView(this).apply { text = "Isolated snapshot retry verification" }
        setContentView(view)
        val mode = intent.getStringExtra("mode") ?: "retry"
        val output = if (mode == "quiescence") "quiescence-diagnostics.json" else "snapshot-retry-diagnostics.json"
        File(filesDir, output).delete()
        lifecycleScope.launch {
            val result = withContext(Dispatchers.IO) {
                try {
                    require(applicationInfo.flags and ApplicationInfo.FLAG_DEBUGGABLE != 0) { "Debug build required" }
                    require(mode in setOf("retry", "quiescence")) { "Diagnostic mode must be retry or quiescence: $mode" }
                    BaseUtil.initializeEnvironment(applicationContext)
                    if (mode == "quiescence") runQuiescence() else JSONObject().put("ok", true).put("cases", JSONArray().apply {
                        put(runFixture("changed-before-pack", afterPack = false, forever = false))
                        put(runFixture("changed-after-pack", afterPack = true, forever = false))
                        put(runFixture("retry-exhausted", afterPack = false, forever = true))
                    })
                } catch (failure: Throwable) {
                    JSONObject().put("ok", false).put("error", failure.stackTraceToString())
                }.also { File(filesDir, output).writeText(it.toString(2), Charsets.UTF_8) }
            }
            view.text = result.toString(2)
            finish()
        }
    }

    private suspend fun runQuiescence(): JSONObject {
        val started = SystemClock.elapsedRealtime()
        val first = root.beginPackageQuiescence("com.tencent.mm", 999)
        val samples = JSONArray().put(quiescenceRecord(first))
        var finished: PackageBackupQuiescenceReport? = null
        try {
            repeat(80) { checkIndex ->
                delay(500)
                val report = requireNotNull(root.assertPackageQuiescence("com.tencent.mm", 999)) { "Guard disappeared during diagnostic" }
                check(report.state == "ACTIVE" && report.remaining.isEmpty()) { "Guard diagnostic failed: $report" }
                if ((checkIndex + 1) % 10 == 0) samples.put(quiescenceRecord(report))
            }
        } finally {
            withContext(NonCancellable) { finished = root.finishPackageQuiescence(first.token) }
        }
        check(finished?.state == "STOPPED") { "Guard diagnostic cleanup failed: $finished" }
        return JSONObject().put("ok", true).put("mode", "quiescence").put("package", "com.tencent.mm")
            .put("userId", 999).put("elapsedMs", SystemClock.elapsedRealtime() - started)
            .put("samples", samples).put("finished", quiescenceRecord(requireNotNull(finished)))
    }

    private fun quiescenceRecord(report: PackageBackupQuiescenceReport) = JSONObject()
        .put("token", report.token).put("package", report.packageName).put("userId", report.userId)
        .put("uid", report.uid).put("exclusiveUid", report.exclusiveUid).put("state", report.state)
        .put("before", JSONArray(report.before.map { JSONObject().put("pid", it.pid).put("uid", it.uid)
            .put("name", it.name).put("startTime", it.startTime) }))
        .put("remaining", JSONArray(report.remaining.map { JSONObject().put("pid", it.pid).put("uid", it.uid)
            .put("name", it.name).put("startTime", it.startTime) }))
        .put("restartedProcesses", report.restartedProcesses).put("killedProcesses", report.killedProcesses)
        .put("checks", report.checks).put("reason", report.reason ?: JSONObject.NULL).put("events", JSONArray(report.events))

    private suspend fun runFixture(name: String, afterPack: Boolean, forever: Boolean): JSONObject {
        val workspace = File(filesDir, "codex-retry-fixture/$name").canonicalFile
        require(workspace.path.startsWith(File(filesDir, "codex-retry-fixture").canonicalPath + "/")) { "Unsafe fixture root" }
        if (workspace.exists()) check(root.deletePathStrict(workspace.path)) { "Cannot clear isolated fixture: $workspace" }
        val source = File(workspace, "source/$PKG")
        check(File(source, "MicroMsg/fixture").mkdirs() && File(source, ".vfs").mkdirs()) { "Cannot create isolated source" }
        val ini = "MicroMsg/fixture/AppBrandComm.db.ini"
        val vfs = ".vfs/fs.bin"
        val contents = linkedMapOf(
            "MicroMsg/fixture/AppBrandComm.db" to "db0000", ini to "ini000",
            "MicroMsg/fixture/AppBrandComm.db-wal" to "wal000", "MicroMsg/fixture/AppBrandComm.db-shm" to "shm000",
            vfs to "vfs000", "unrelated.bin" to "unchanged-content")
        contents.forEach { (path, bytes) -> File(source, path).writeText(bytes, Charsets.UTF_8) }
        val initial = scan(source, emptyList(), emptySet()).entries
        val store = LocalStore(File(workspace, "remote-store"))
        val coordinator = SnapshotCommitCoordinator(store, Chain.packagesRoot("/isolated", PKG, 999))
        val logs = JSONArray()
        val rescans = JSONArray()
        var attempts = 0
        var captured: SnapshotCommitCoordinator.UploadObject? = null
        var afterPackMutationDone = false
        fun mutate(round: Int) {
            File(source, ini).writeText("ini%03d".format(round + 1), Charsets.UTF_8)
            File(source, vfs).writeText("vfs%03d".format(round + 1), Charsets.UTF_8)
            File(source, "MicroMsg/fixture/AppBrandComm.db-wal").writeText("wal%03d".format(round + 1), Charsets.UTF_8)
        }
        val outcome = runCatching {
            PackageSnapshotStableRetry.prepare(initial,
                attempt = { entries, round ->
                    attempts++
                    if (!afterPack && (round == 0 || forever)) mutate(round)
                    val local = File(workspace, "packed")
                    if (local.exists()) check(root.deletePathStrict(local.path)) { "Cannot clear isolated archive attempt" }
                    check(local.mkdir()) { "Cannot create isolated archive attempt" }
                    val packed = PackageSnapshotPacking.pack(root, local, source.path,
                        entries.filter { it.type == Chain.EntryType.FILE }.sortedBy { it.path },
                        "base", "user.tar", "TAR", "", Long.MAX_VALUE, "isolated-case=$name attempt=$round")
                    captured = packed.upload
                    PackageSnapshotStableRetry.Attempt(packed.upload, packed.changedPaths, packed.packingFailure)
                },
                rescan = { entries, forced ->
                    if (afterPack && !afterPackMutationDone) {
                        mutate(0)
                        afterPackMutationDone = true
                    }
                    val scan = scan(source, entries, forced)
                    rescans.put(JSONObject().put("forcedHashPaths", JSONArray(forced.sorted()))
                        .put("hashedBytes", scan.hashedBytes).put("reusedFiles", scan.reusedFiles))
                    scan.entries
                },
                onRetry = { event -> logs.put(JSONObject().put("retry", event.retry).put("attempt", event.attempt)
                    .put("exhausted", event.exhausted).put("changedPaths", JSONArray(event.changedPaths.sorted()))
                    .put("changedFiles", event.changedFilePaths.size)
                    .put("forcedHashPaths", JSONArray(event.forcedHashPaths.sorted()))) })
        }
        if (forever) {
            val failure = outcome.exceptionOrNull()
            check(failure != null && failure.message.orEmpty().contains("3 retries (4 attempts)")) { "Changing fixture did not exhaust retries: $outcome" }
            check(attempts == 4 && store.headCommits == 0 && store.objectUploads == 0 && coordinator.readHead() == null) { "Exhausted fixture was committed" }
            return JSONObject().put("name", name).put("passed", true).put("attempts", attempts)
                .put("headCommits", store.headCommits).put("objectUploads", store.objectUploads)
                .put("failure", failure.message).put("retryLogs", logs).put("rescans", rescans)
        }
        val stable = outcome.getOrThrow()
        check(stable.retries == 1 && attempts == 2) { "Expected one bounded retry: retries=${stable.retries} attempts=$attempts" }
        val obj = stable.value.`object`
        val manifest = Chain.SnapshotManifest(snapshotId = "retry-$name", dataType = DataType.PACKAGE_USER.type,
            createdAt = System.currentTimeMillis(), archivePrefix = PKG, compressionType = "TAR", base = obj,
            entries = stable.entries, ancestorIds = emptyList(),
            exclusionList = listOf(".ota", "cache", "lib", "code_cache", "no_backup").map { "$PKG/$it" })
        check(Chain.parseManifest(Chain.serializeManifest(manifest)) != null) { "Final manifest did not parse" }
        val committed = coordinator.commit(manifest, mapOf(obj.objectId to stable.value))
        val head = requireNotNull(coordinator.readHead()) { "Isolated committed head missing" }
        check(head == committed && head.snapshots[DataType.PACKAGE_USER.type] == manifest.snapshotId) { "Isolated head read-back mismatch" }
        val persisted = requireNotNull(coordinator.readManifest(manifest.snapshotId)) { "Isolated committed manifest missing" }
        check(persisted == Chain.canonical(manifest)) { "Isolated committed manifest read-back mismatch" }
        coordinator.verifyRemoteChain(persisted.snapshotId)
        val storedUpload = SnapshotCommitCoordinator.UploadObject(obj,
            obj.parts.associate { it.name to store.localFile("${coordinator.objectDir(obj.objectId)}/${it.name}") }, stable.value.md5Text)
        // The same archive is replayed as v1 and as a flattened v2 representation.
        val v1 = restore(workspace, "v1", persisted, null, storedUpload)
        val logical = Logical.flatten(persisted, "logical-$name") { null }
        val v2 = restore(workspace, "v2", persisted, logical, storedUpload)
        check(rescans.getJSONObject(0).getJSONArray("forcedHashPaths").let { array ->
            (0 until array.length()).none { array.getString(it) == "unrelated.bin" }
        }) { "Retry rehashed an unrelated file" }
        check(captured != null) { "No final immutable archive" }
        return JSONObject().put("name", name).put("passed", true).put("attempts", attempts)
            .put("retries", stable.retries).put("headCommits", store.headCommits).put("objectUploads", store.objectUploads)
            .put("head", JSONObject(Chain.serializeHead(head))).put("manifestReadBack", true)
            .put("retryLogs", logs).put("rescans", rescans)
            .put("v1", v1).put("v2", v2).put("finalEntries", JSONArray(stable.entries.sortedBy { it.path }.map(::record)))
    }

    private data class Scan(val entries: List<Chain.SnapshotEntry>, val hashedBytes: Long, val reusedFiles: Int)
    private suspend fun scan(source: File, previous: List<Chain.SnapshotEntry>, forced: Set<String>): Scan {
        val result = root.scanFileTreeStrictWithFilters(source.path, emptyList(), emptyList(), previous, forceHashPaths = forced)
        check(result.ok) { "Isolated retry scan failed: ${result.error}" }
        val entries = result.entries.map { entry -> Chain.SnapshotEntry(entry.path, when (entry.type) {
            SnapshotEntryParcelable.TYPE_FILE -> Chain.EntryType.FILE
            SnapshotEntryParcelable.TYPE_DIR -> Chain.EntryType.DIR
            SnapshotEntryParcelable.TYPE_SYMLINK -> Chain.EntryType.SYMLINK
            else -> error("Unexpected fixture entry type: ${entry.type}")
        }, entry.size, entry.mtime, entry.mode, entry.uid, entry.gid, entry.symlinkTarget,
            entry.contentSha256, entry.dev, entry.inode, entry.mtimeNanos) }
        PackageSnapshotTreeValidation.validate(entries)
        return Scan(entries, result.hashedBytes, result.reusedFiles)
    }

    private suspend fun restore(workspace: File, name: String, legacy: Chain.SnapshotManifest,
        logical: Logical.Build?, upload: SnapshotCommitCoordinator.UploadObject): JSONObject {
        val parent = File(workspace, name)
        check(root.mkdirsStrict(parent.path)) { "Cannot create isolated restore parent" }
        val stage = File(parent, ".databackup-${UUID.randomUUID()}")
        val destination = File(parent, PKG)
        check(root.createSnapshotStage(stage.path)) { "Cannot create isolated restore stage" }
        var installed = false
        try {
            val consume: suspend (Chain.SnapshotObject, List<SnapshotTar.Member>) -> Unit = { obj, members ->
                check(obj == upload.`object`) { "Replay selected a different archive" }
                val archive = upload.partFiles.values.single()
                val plan = File.createTempFile("retry-plan", ".tmp", cacheDir)
                try {
                    SnapshotTar.writePlan(plan.outputStream(), members)
                    ParcelFileDescriptor.open(archive, ParcelFileDescriptor.MODE_READ_ONLY).use { data ->
                        ParcelFileDescriptor.open(plan, ParcelFileDescriptor.MODE_READ_ONLY).use { expected ->
                            check(root.extractSnapshotStream(data, expected, stage.path, "TAR")) { "Isolated archive replay failed" }
                        }
                    }
                } finally { plan.delete() }
            }
            if (logical == null) PackageSnapshotReplay.replay(legacy, DataType.PACKAGE_USER, PKG, { null }, consume = consume)
            else PackageSnapshotReplay.replay(logical.manifest, DataType.PACKAGE_USER, PKG, { logical.memberCatalogs[it.objectId] }, consume = consume)
            val text = logical?.manifest?.let(Logical::serializeManifest) ?: Chain.serializeManifest(legacy)
            val file = File.createTempFile("retry-manifest", ".json", cacheDir)
            try {
                file.writeText(text, Charsets.UTF_8)
                ParcelFileDescriptor.open(file, ParcelFileDescriptor.MODE_READ_ONLY).use { descriptor ->
                    check(root.installSnapshotTree(stage.path, destination.path, descriptor, true, emptyList(), Process.myUid(), Process.myUid())) { "Isolated install failed" }
                    installed = true
                }
            } finally { file.delete() }
            val actual = scan(destination, emptyList(), emptySet()).entries
            val expected = legacy.entries.associate { it.path to record(it).toString() }
            val restored = actual.associate { it.path to record(it).toString() }
            check(expected == restored) { "Retry restore differs: mode=$name expected=$expected actual=$restored" }
            check(root.finishSnapshotInstall(stage.path, true)) { "Isolated install commit failed" }
            installed = false
            return JSONObject().put("mode", name).put("passed", true).put("comparedEntries", actual.size)
        } finally {
            if (installed) check(root.finishSnapshotInstall(stage.path, false)) { "Isolated restore rollback failed" }
            check(root.deletePathStrict(stage.path)) { "Isolated stage cleanup failed" }
        }
    }

    private fun record(entry: Chain.SnapshotEntry) = JSONObject().put("path", entry.path).put("type", entry.type.name)
        .put("size", if (entry.type == Chain.EntryType.FILE) entry.size else JSONObject.NULL)
        .put("sha256", entry.contentSha256 ?: JSONObject.NULL).put("target", entry.symlinkTarget ?: JSONObject.NULL)
        .put("mode", entry.mode).put("uid", entry.uid).put("gid", entry.gid).put("mtime", entry.mtime)

    /** Real coordinator I/O in a fixed app-private directory; no endpoint or cloud is involved. */
    private class LocalStore(directory: File) : SnapshotRemoteStore {
        private val base = directory.canonicalFile.apply { check(mkdirs()) { "Cannot create isolated store" } }
        var objectUploads = 0
            private set
        var headCommits = 0
            private set

        fun localFile(path: String): File = File(base, path.trim('/')).canonicalFile.also {
            require(it == base || it.path.startsWith(base.path + "/")) { "Unsafe isolated store path: $path" }
        }
        override fun existsStrict(path: String) = localFile(path).exists()
        override fun listEntriesStrict(dir: String): List<SnapshotRemoteStore.RemoteEntry>? {
            val file = localFile(dir)
            if (!file.exists()) return null
            check(file.isDirectory) { "Not an isolated store directory: $dir" }
            return requireNotNull(file.listFiles()) { "Cannot list isolated store: $dir" }.map {
                SnapshotRemoteStore.RemoteEntry(it.name, if (it.isDirectory) 0 else it.length(), it.isDirectory)
            }
        }
        override fun readTextStrict(path: String) = localFile(path).let { if (it.exists()) it.readText(Charsets.UTF_8) else null }
        override fun openInputStreamStrict(path: String) = localFile(path).let { if (it.exists()) it.inputStream() else null }
        override fun mkdirsStrict(dir: String) { val file = localFile(dir); check(file.isDirectory || file.mkdirs()) { "Cannot create isolated store directory: $dir" } }
        override fun writeNewTextStrict(path: String, text: String) {
            val file = localFile(path)
            mkdirsStrict(path.substringBeforeLast('/', ""))
            check(file.createNewFile()) { "Isolated immutable text already exists: $path" }
            file.writeText(text, Charsets.UTF_8)
            check(file.readText(Charsets.UTF_8) == text) { "Isolated text read-back failed: $path" }
        }
        override fun uploadNewFileStrict(localFile: File, remoteDir: String, onUploading: (Long, Long) -> Unit) {
            mkdirsStrict(remoteDir)
            localFile.copyTo(this.localFile("$remoteDir/${localFile.name}"), overwrite = false)
            objectUploads++
            onUploading(localFile.length(), localFile.length())
        }
        override fun replaceTextStrict(path: String, text: String) {
            val file = localFile(path)
            mkdirsStrict(path.substringBeforeLast('/', ""))
            val temporary = File(file.parentFile, "${file.name}.tmp-${UUID.randomUUID()}")
            try {
                temporary.writeText(text, Charsets.UTF_8)
                check(temporary.renameTo(file)) { "Isolated head publish failed: $path" }
                check(file.readText(Charsets.UTF_8) == text) { "Isolated head read-back failed: $path" }
                if (file.name == Chain.headRelativePath()) headCommits++
            } finally { temporary.delete() }
        }
        override fun deleteFileStrict(path: String) { val file = localFile(path); check(!file.exists() || file.delete()) { "Cannot delete isolated store file: $path" } }
        override fun deleteDirRecursivelyStrict(dir: String) {
            val file = localFile(dir)
            require(file != base) { "Cannot delete isolated store root" }
            check(!file.exists() || file.deleteRecursively()) { "Cannot delete isolated store directory: $dir" }
        }
    }

    companion object { private const val PKG = "com.codex.retrytest" }
}
