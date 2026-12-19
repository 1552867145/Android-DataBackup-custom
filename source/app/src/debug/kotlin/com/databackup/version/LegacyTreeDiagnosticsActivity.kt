package com.databackup.version

import android.content.pm.ApplicationInfo
import android.os.Bundle
import android.os.ParcelFileDescriptor
import android.os.Process
import android.system.Os
import android.util.Base64
import android.util.Log
import android.widget.TextView
import androidx.appcompat.app.AppCompatActivity
import androidx.lifecycle.lifecycleScope
import com.xayah.core.model.DataType
import com.xayah.core.rootservice.parcelables.SnapshotEntryParcelable
import com.xayah.core.rootservice.service.RemoteRootService
import com.xayah.core.service.util.PackageSnapshotPacking
import com.xayah.core.service.util.PackageSnapshotReplay
import com.xayah.core.util.FileSnapshotChainUtil as Chain
import com.xayah.core.util.PackageLogicalSnapshot as Logical
import com.xayah.core.util.SnapshotCommitCoordinator
import com.xayah.core.util.SnapshotTar
import com.xayah.core.util.command.BaseUtil
import dagger.hilt.android.AndroidEntryPoint
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.json.JSONArray
import org.json.JSONObject
import java.io.File
import java.io.OutputStream
import java.security.MessageDigest
import java.util.UUID
import javax.inject.Inject

/** Fixed app-private synthetic input; no cloud, real package, or selectable filesystem path. */
@AndroidEntryPoint
class LegacyTreeDiagnosticsActivity : AppCompatActivity() {
    @Inject lateinit var root: RemoteRootService
    private val pkg = "synthetic.package"
    private val uid get() = Process.myUid()

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        val view = TextView(this).apply { text = "Isolated legacy tree compatibility" }
        setContentView(view)
        lifecycleScope.launch {
            val result = withContext(Dispatchers.IO) {
                try {
                    require(applicationInfo.flags and ApplicationInfo.FLAG_DEBUGGABLE != 0) { "Debug build required" }
                    BaseUtil.initializeEnvironment(applicationContext)
                    runFixture()
                } catch (failure: Throwable) {
                    Log.e("LegacyTreeDiagnostics", "Fixture failed", failure)
                    JSONObject().put("passed", false).put("error", failure.stackTraceToString())
                }.also { File(filesDir, "compatfix-diagnostics.json").writeText(it.toString(2), Charsets.UTF_8) }
            }
            view.text = result.toString(2)
            finish()
        }
    }

    private suspend fun runFixture(): JSONObject {
        val input = File(filesDir, "compatfix-legacy-input.json")
        require(input.isFile && input.length() <= 1024 * 1024) { "Missing/big fixed legacy input" }
        val envelope = JSONObject(input.readText(Charsets.UTF_8))
        require(envelope.getString("generatorVersion") == "3.16.3-headfix.3") { "Wrong legacy generator" }
        fun legacy(key: String, hashKey: String): Chain.SnapshotManifest {
            val text = envelope.getString(key)
            check(hash(text.toByteArray(), "SHA-256") == envelope.getString(hashKey)) { "Legacy input hash mismatch: $key" }
            return requireNotNull(Chain.parseManifest(text)) { "Legacy manifest did not parse: $key" }.also {
                require(it.archivePrefix == pkg && it.dataType == "user" && it.compressionType == "TAR") { "Wrong isolated legacy package/type" }
            }
        }
        val old = legacy("manifestText", "manifestSha256")
        val sparse = legacy("sparseManifestText", "sparseManifestSha256")
        val workspace = File(filesDir, "compatfix-isolated")
        require(workspace.parentFile!!.canonicalFile == filesDir.canonicalFile) { "Unsafe fixture workspace" }
        if (workspace.exists()) check(root.deletePathStrict(workspace.path)) { "Cannot clear fixed fixture workspace" }
        check(workspace.mkdir()) { "Cannot create fixed fixture workspace" }
        val archive = File(workspace, "legacy.tar")
        archive.writeBytes(Base64.decode(envelope.getString("baseTarBase64"), Base64.DEFAULT))
        check(archive.length() == old.base.totalSize && hash(archive.readBytes(), "MD5") == old.base.md5) { "Legacy archive does not match old manifest" }
        val archives = mutableMapOf(old.base.objectId to archive)
        // This synthetic extension tests a missing link parent; its source is explicitly reported.
        val extended = sparse.copy(entries = sparse.entries.map {
            if (it.type == Chain.EntryType.SYMLINK) it.copy(path = "link-parent/${it.path}") else it
        })
        val cases = JSONArray()
        suspend fun case(name: String, work: suspend () -> JSONObject) {
            val result = try { work().put("name", name).put("passed", true) } catch (failure: Throwable) {
                Log.e("LegacyTreeDiagnostics", "Case failed: $name", failure)
                JSONObject().put("name", name).put("passed", false).put("error", failure.stackTraceToString())
            }
            cases.put(result)
        }
        val source = File(workspace, "source/$pkg").apply { check(mkdirs()) }
        for (entry in old.entries) if (entry.type == Chain.EntryType.DIR) check(File(source, entry.path).isDirectory || File(source, entry.path).mkdirs())
        val files = envelope.getJSONArray("files")
        for (index in 0 until files.length()) {
            val item = files.getJSONObject(index)
            val path = item.getString("path")
            require(Chain.isSafeRelativePath(path)) { "Unsafe synthetic source path: $path" }
            val file = File(source, path)
            check(file.parentFile!!.isDirectory || file.parentFile!!.mkdirs())
            file.writeText(item.getString("contentUtf8"), Charsets.UTF_8)
        }
        for (entry in old.entries) if (entry.type == Chain.EntryType.SYMLINK) Os.symlink(requireNotNull(entry.symlinkTarget), File(source, entry.path).path)
        File(source, old.entries.first { it.path.endsWith("/LOG.old") }.path).appendText("incremental-state\n", Charsets.UTF_8)
        val currentEntries = scan(source)
        val diff = Chain.diff(old.entries, currentEntries)
        val oldFiles = old.entries.filter { it.type == Chain.EntryType.FILE }.associateBy { it.path }
        val moves = diff.moves.filter { oldFiles.containsKey(it.from) }
        val tombstones = (diff.tombstones + diff.moves.filter { !oldFiles.containsKey(it.from) }.map { it.from }).distinct().sorted()
        val packedDir = File(workspace, "delta").apply { check(mkdir()) }
        val upload = requireNotNull(PackageSnapshotPacking.pack(root, packedDir, source.path,
            diff.packedEntries.filter { it.type == Chain.EntryType.FILE }.sortedBy { it.path },
            "compat-delta", "user.tar", "TAR", "", Long.MAX_VALUE, "isolated-legacy-increment").upload) { "Incremental pack failed" }
        archives[upload.`object`.objectId] = upload.partFiles.values.single()
        val increment = old.copy(snapshotId = "compat-increment", parentSnapshotId = old.snapshotId,
            createdAt = System.currentTimeMillis(), ancestorIds = listOf(old.snapshotId), entries = currentEntries,
            deltaSteps = listOf(Chain.DeltaStep(1, upload.`object`, tombstones, moves)))
        check(Chain.parseManifest(Chain.serializeManifest(increment)) != null) { "Increment manifest did not parse" }
        val logicalIncrement = Logical.flatten(increment, "compat-increment-v2") { if (it == old.snapshotId) old else null }
        val logicalSparse = Logical.flatten(extended, "compat-sparse-v2") { null }
        case("old-v1-increment-root-restore") { restore(workspace, "increment-v1", increment, null, archives, old) }
        case("increment-v2-root-restore") { restore(workspace, "increment-v2", increment, logicalIncrement, archives, old) }
        case("sparse-v1-clean") { restore(workspace, "sparse-v1", extended, null, archives) }
        case("sparse-v2-clean") { restore(workspace, "sparse-v2", extended, logicalSparse, archives) }
        case("sparse-v1-dirty") { restore(workspace, "sparse-dirty", extended, null, archives, dirty = true) }
        case("file-and-link-ancestor-rejected") { rejectAncestors(workspace, sparse) }
        val passed = (0 until cases.length()).all { cases.getJSONObject(it).getBoolean("passed") }
        return JSONObject().put("passed", passed).put("cases", cases).put("scenarioCount", cases.length())
            .put("generatorVersion", envelope.getString("generatorVersion"))
            .put("generatorSourceTree", envelope.getString("generatorSourceTree"))
            .put("legacyManifestSha256", envelope.getString("manifestSha256"))
            .put("sparseManifestSha256", envelope.getString("sparseManifestSha256"))
            .put("sparseExtension", "current synthetic link-path extension of old-codec sparse input")
            .put("cloudAccess", false)
    }

    private suspend fun restore(workspace: File, name: String, legacy: Chain.SnapshotManifest,
        logical: Logical.Build?, archives: Map<String, File>, parentManifest: Chain.SnapshotManifest? = null,
        dirty: Boolean = false): JSONObject {
        val parent = File(workspace, name).apply { check(mkdir()) }
        val destination = File(parent, pkg)
        val implicit = legacy.entries.flatMap { entry ->
            entry.path.split('/').dropLast(1).runningFold("") { prefix, part -> if (prefix.isEmpty()) part else "$prefix/$part" }.drop(1)
        }.toSet() - legacy.entries.filter { it.type == Chain.EntryType.DIR }.map { it.path }.toSet()
        val retained = if (dirty) implicit.first { it == "app_webview" } else null
        if (dirty) {
            check(destination.mkdir())
            val existing = File(destination, requireNotNull(retained)).apply { check(mkdir()) }
            Os.chmod(existing.path, 0x1e8)
            check(existing.setLastModified(1700000123000L))
            File(destination, "retained-extra").writeText("keep", Charsets.UTF_8)
        }
        val stage = File(parent, ".databackup-${UUID.randomUUID()}")
        check(root.createSnapshotStage(stage.path))
        var installed = false
        try {
            val consume: suspend (Chain.SnapshotObject, List<SnapshotTar.Member>) -> Unit = { obj, members ->
                val archive = requireNotNull(archives[obj.objectId]) { "Missing fixture archive: ${obj.objectId}" }
                withDescriptor({ SnapshotTar.writePlan(it, members) }) { plan ->
                    ParcelFileDescriptor.open(archive, ParcelFileDescriptor.MODE_READ_ONLY).use { data ->
                        check(root.extractSnapshotStream(data, plan, stage.path, "TAR")) { "Fixture replay failed: $name" }
                    }
                }
            }
            if (logical == null) PackageSnapshotReplay.replay(legacy, DataType.PACKAGE_USER, pkg,
                { if (it == parentManifest?.snapshotId) parentManifest else null }, consume = consume)
            else PackageSnapshotReplay.replay(logical.manifest, DataType.PACKAGE_USER, pkg,
                { logical.memberCatalogs[it.objectId] }, consume = consume)
            withDescriptor({ it.write((logical?.manifest?.let(Logical::serializeManifest) ?: Chain.serializeManifest(legacy)).toByteArray()) }) { manifest ->
                check(root.installSnapshotTree(stage.path, destination.path, manifest, !dirty, emptyList(), uid, uid)) { "Fixture install failed: $name" }
                installed = true
            }
            val actual = scan(destination).associateBy { it.path }
            for (expected in legacy.entries) {
                val observed = requireNotNull(actual[expected.path]) { "Missing restored entry: ${expected.path}" }
                check(expected.type == observed.type && expected.contentSha256 == observed.contentSha256 && expected.symlinkTarget == observed.symlinkTarget &&
                    expected.mode == observed.mode && expected.mtime == observed.mtime && observed.uid == uid && observed.gid == uid &&
                    (expected.type != Chain.EntryType.FILE || expected.size == observed.size)) { "Restored entry differs: expected=$expected actual=$observed" }
            }
            for (path in implicit) {
                val entry = requireNotNull(actual[path]) { "Missing structural parent: $path" }
                check(entry.type == Chain.EntryType.DIR && entry.uid == uid && entry.gid == uid) { "Implicit directory ownership/type differs: $entry" }
                if (path == retained) check(entry.mode == 0x1e8 && entry.mtime == 1700000123L) { "Dirty implicit metadata was changed: $entry" }
                else check(entry.mode == 0x1c0) { "New implicit directory policy differs: $entry" }
            }
            val allowed = legacy.entries.map { it.path }.toSet() + implicit + if (dirty) setOf("retained-extra") else emptySet()
            check(actual.keys == allowed) { "Unexpected restored entries: actual=${actual.keys} expected=$allowed" }
            check(root.finishSnapshotInstall(stage.path, true))
            installed = false
            return JSONObject().put("comparedEntries", legacy.entries.size).put("implicitDirectories", JSONArray(implicit.sorted()))
                .put("implicitMetadata", "unknown; new 0700/target owner, dirty existing values retained")
                .put("clean", !dirty).put("targetUid", uid).put("retainedExtra", dirty)
        } finally {
            if (installed) check(root.finishSnapshotInstall(stage.path, false)) { "Fixture rollback failed: $name" }
            check(root.deletePathStrict(stage.path)) { "Fixture stage cleanup failed: $name" }
        }
    }

    private suspend fun rejectAncestors(workspace: File, legacy: Chain.SnapshotManifest): JSONObject {
        val outside = File(workspace, "outside").apply { check(mkdir()) }
        val sentinel = File(outside, "sentinel").apply { writeText("unchanged", Charsets.UTF_8) }
        val original = sentinel.readBytes()
        val errors = JSONArray()
        for (type in listOf(Chain.EntryType.SYMLINK, Chain.EntryType.FILE)) {
            val parent = File(workspace, "reject-${type.name}").apply { check(mkdir()) }
            val stage = File(parent, ".databackup-${UUID.randomUUID()}")
            check(root.createSnapshotStage(stage.path))
            try {
                val ancestor = Chain.SnapshotEntry("blocked", type, 0, 1700000000L, 0x1c0, uid, uid,
                    symlinkTarget = if (type == Chain.EntryType.SYMLINK) outside.path else null,
                    contentSha256 = if (type == Chain.EntryType.FILE) hash(byteArrayOf(), "SHA-256") else null)
                val child = legacy.entries.first { it.type == Chain.EntryType.FILE }.copy(path = "blocked/child")
                val invalid = legacy.copy(snapshotId = "invalid-${type.name}", entries = listOf(ancestor, child))
                var failure: Throwable? = null
                withDescriptor({ it.write(Chain.serializeManifest(invalid).toByteArray()) }) { fd ->
                    failure = runCatching { root.installSnapshotTree(stage.path, File(parent, pkg).path, fd, true, emptyList(), uid, uid) }.exceptionOrNull()
                }
                check(failure != null) { "Explicit $type ancestor was accepted" }
                check(scan(File(stage, "new")).isEmpty()) { "Invalid manifest wrote into stage" }
                check(sentinel.readBytes().contentEquals(original) && outside.listFiles()!!.size == 1) { "Outside sentinel changed" }
                errors.put(JSONObject().put("type", type.name).put("error", requireNotNull(failure).stackTraceToString()))
            } finally { check(root.deletePathStrict(stage.path)) }
        }
        return JSONObject().put("rejected", errors).put("outsideSentinelUnchanged", true).put("stageWrites", 0)
    }

    private suspend fun scan(path: File): List<Chain.SnapshotEntry> {
        val result = root.scanFileTreeStrict(path.path)
        check(result.ok) { "Fixture scan failed: ${result.error}" }
        return result.entries.map { Chain.SnapshotEntry(it.path, when (it.type) {
            SnapshotEntryParcelable.TYPE_FILE -> Chain.EntryType.FILE
            SnapshotEntryParcelable.TYPE_DIR -> Chain.EntryType.DIR
            SnapshotEntryParcelable.TYPE_SYMLINK -> Chain.EntryType.SYMLINK
            else -> error("Invalid fixture scan type: ${it.type}")
        }, it.size, it.mtime, it.mode, it.uid, it.gid, it.symlinkTarget, it.contentSha256, it.dev, it.inode, it.mtimeNanos) }
    }
    private suspend fun withDescriptor(write: (OutputStream) -> Unit, use: suspend (ParcelFileDescriptor) -> Unit) {
        val file = File.createTempFile("compat-fixture-", ".tmp", cacheDir)
        try {
            file.outputStream().use(write)
            ParcelFileDescriptor.open(file, ParcelFileDescriptor.MODE_READ_ONLY).use { use(it) }
        } finally { file.delete() }
    }
    private fun hash(bytes: ByteArray, algorithm: String) = MessageDigest.getInstance(algorithm).digest(bytes).joinToString("") { "%02x".format(it.toInt() and 255) }
}
