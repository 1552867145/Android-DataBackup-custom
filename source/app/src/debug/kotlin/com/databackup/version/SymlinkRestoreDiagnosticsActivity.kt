package com.databackup.version

import android.content.pm.ApplicationInfo
import android.os.Bundle
import android.os.ParcelFileDescriptor
import android.util.Log
import android.widget.TextView
import androidx.appcompat.app.AppCompatActivity
import androidx.lifecycle.lifecycleScope
import com.xayah.core.model.DataType
import com.xayah.core.rootservice.parcelables.SnapshotEntryParcelable
import com.xayah.core.rootservice.service.RemoteRootService
import com.xayah.core.service.util.PackageSnapshotReplay
import com.xayah.core.util.FileSnapshotChainUtil as Chain
import com.xayah.core.util.PackageLogicalSnapshot as Logical
import com.xayah.core.util.PackageSnapshotTreeValidation
import com.xayah.core.util.SnapshotTar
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

/** ADB-only fixture under one fixed temporary root; absent from release builds. */
@AndroidEntryPoint
class SymlinkRestoreDiagnosticsActivity : AppCompatActivity() {
    @Inject lateinit var root: RemoteRootService

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        val view = TextView(this).apply { text = "Isolated absolute symlink restore" }
        setContentView(view)
        lifecycleScope.launch {
            val result = withContext(Dispatchers.IO) {
                try {
                    require(applicationInfo.flags and ApplicationInfo.FLAG_DEBUGGABLE != 0) { "Debug build required" }
                    runFixture()
                } catch (failure: Throwable) {
                    JSONObject().put("ok", false).put("error", failure.stackTraceToString())
                }.also {
                    File(filesDir, "symlink-diagnostics.json").writeText(it.toString(2), Charsets.UTF_8)
                }
            }
            view.text = result.toString(2)
            Log.i("SymlinkDiagnostics", result.toString())
            finish()
        }
    }

    private suspend fun runFixture(): JSONObject {
        val source = "$LOCAL/source/$PKG"
        val scanned = root.scanFileTreeStrict(source)
        check(scanned.ok) { "Fixture scan failed: ${scanned.error}" }
        check(scanned.skippedSpecialFiles >= 2) { "Fixture must include FIFO and socket: actual=${scanned.skippedSpecialFiles}" }
        val entries = scanned.entries.map { entry ->
            Chain.SnapshotEntry(entry.path, kind(entry.type), entry.size, entry.mtime, entry.mode,
                entry.uid, entry.gid, entry.symlinkTarget, entry.contentSha256, entry.dev, entry.inode, entry.mtimeNanos)
        }
        PackageSnapshotTreeValidation.validate(entries)
        check(entries.any { it.type == Chain.EntryType.SYMLINK && it.symlinkTarget?.startsWith('/') == true }) {
            "Fixture needs an absolute link"
        }
        check(entries.any { it.mtime < 0L }) { "Fixture needs a pre-epoch timestamp" }
        val repeated = root.scanFileTreeStrictWithFilters(source, emptyList(), emptyList(), entries)
        check(repeated.ok && repeated.hashedBytes == 0L) { "Repeated scan did not reuse hashes: ${repeated.error}" }
        val archive = root.readBytes("$LOCAL/data.tar")
        check(archive.isNotEmpty()) { "Fixture archive is missing" }
        val obj = Chain.SnapshotObject("base", "user.tar", digest("MD5", archive), archive.size.toLong(),
            listOf(Chain.ObjectPart("user.tar", archive.size.toLong())))
        val legacy = Chain.SnapshotManifest(snapshotId = "absolute-links-v1", dataType = DataType.PACKAGE_USER.type,
            createdAt = System.currentTimeMillis(), archivePrefix = PKG, compressionType = "TAR", base = obj,
            entries = entries, ancestorIds = emptyList(),
            exclusionList = listOf(".ota", "cache", "lib", "code_cache", "no_backup").map { "$PKG/$it" })
        val logical = Logical.flatten(legacy, "absolute-links-v2") { null }
        val reports = JSONArray()
        reports.put(restore("v1", legacy, null, archive))
        reports.put(restore("v2", legacy, logical, archive))
        val changedDirectories = legacy.copy(snapshotId = "changed-directory-metadata", entries = entries.map {
            if (it.type == Chain.EntryType.DIR) it.copy(mode = 0x1ed, mtime = 1700000123L) else it
        })
        val changedLogical = Logical.flatten(changedDirectories, "changed-directory-v2") { null }
        reports.put(restore("v2", changedDirectories, changedLogical, archive, rollbackExpected = entries))
        val rejectedDescendant = rejectDescendant(legacy)

        // This path resolves through the restored absolute link to an outside sentinel.
        // The production metadata service must reject it before changing mode/ownership/mtime.
        val sentinelBefore = root.scanFileTreeStrict("$LOCAL/outside")
        check(sentinelBefore.ok) { "Outside sentinel scan failed: ${sentinelBefore.error}" }
        val throughLink = SnapshotEntryParcelable("$LOCAL/v2/$PKG/absolute/sentinel.txt",
            SnapshotEntryParcelable.TYPE_FILE, 0, 0, 0, 1001, 1001)
        check(!root.applySnapshotMetadata(listOf(throughLink))) { "Metadata write traversed a symlink" }
        val sentinelAfter = root.scanFileTreeStrict("$LOCAL/outside")
        check(sentinelAfter.ok && sentinelBefore.entries.map { record(it).toString() } == sentinelAfter.entries.map { record(it).toString() }) {
            "Outside sentinel was modified"
        }
        return JSONObject().put("ok", true).put("restores", reports).put("comparedEntries", entries.size)
            .put("skippedSpecialFiles", scanned.skippedSpecialFiles)
            .put("skippedSpecialExamples", JSONArray(scanned.skippedSpecialExamples))
            .put("repeatHashedBytes", repeated.hashedBytes).put("repeatReusedFiles", repeated.reusedFiles)
            .put("symlinkDescendantRejectedBeforeWrite", rejectedDescendant)
            .put("symlinkMetadataTraversalRejected", true).put("outsideSentinelUnchanged", true)
    }

    private suspend fun rejectDescendant(legacy: Chain.SnapshotManifest): Boolean {
        val parent = "$LOCAL/reject"
        check(root.mkdirsStrict(parent)) { "Cannot create invalid-manifest fixture parent" }
        val stage = "$parent/.databackup-${UUID.randomUUID()}"
        check(root.createSnapshotStage(stage)) { "Cannot create invalid-manifest fixture stage" }
        try {
            val child = legacy.entries.first { it.type == Chain.EntryType.FILE }.copy(path = "absolute/child.txt")
            val invalid = legacy.copy(snapshotId = "invalid-link-descendant", entries = legacy.entries + child)
            var rejected = false
            withDescriptor({ it.write(Chain.serializeManifest(invalid).toByteArray(Charsets.UTF_8)) }) { manifest ->
                rejected = runCatching { root.installSnapshotTree(stage, "$parent/$PKG", manifest, true, emptyList(), 1000, 1000) }
                    .isFailure
            }
            val untouchedStage = root.scanFileTreeStrict("$stage/new")
            check(rejected && untouchedStage.ok && untouchedStage.entries.isEmpty()) {
                "Symlink descendant must be rejected before writing: rejected=$rejected error=${untouchedStage.error} entries=${untouchedStage.entries.map { it.path }}"
            }
            return true
        } finally { check(root.deletePathStrict(stage)) { "Invalid-manifest fixture cleanup failed" } }
    }

    private suspend fun restore(mode: String, legacy: Chain.SnapshotManifest, logical: Logical.Build?, archive: ByteArray,
        rollbackExpected: List<Chain.SnapshotEntry>? = null): JSONObject {
        val parent = "$LOCAL/$mode"
        val destination = "$parent/$PKG"
        check(root.mkdirsStrict(parent)) { "Cannot create fixture parent: $parent" }
        val stage = "$parent/.databackup-${UUID.randomUUID()}"
        check(root.createSnapshotStage(stage)) { "Cannot create fixture stage: $stage" }
        var installed = false
        try {
            val consume: suspend (Chain.SnapshotObject, List<SnapshotTar.Member>) -> Unit = { _, members ->
                withDescriptor({ it.write(archive) }) { data ->
                    withDescriptor({ SnapshotTar.writePlan(it, members) }) { plan ->
                        check(root.extractSnapshotStream(data, plan, stage, "TAR")) { "Fixture extraction failed: $mode" }
                    }
                }
            }
            if (logical == null) PackageSnapshotReplay.replay(legacy, DataType.PACKAGE_USER, PKG, { null }, consume = consume)
            else PackageSnapshotReplay.replay(logical.manifest, DataType.PACKAGE_USER, PKG,
                { logical.memberCatalogs[it.objectId] }, consume = consume)
            val text = logical?.manifest?.let(Logical::serializeManifest) ?: Chain.serializeManifest(legacy)
            withDescriptor({ it.write(text.toByteArray(Charsets.UTF_8)) }) { manifest ->
                check(root.installSnapshotTree(stage, destination, manifest, rollbackExpected == null, emptyList(), 1000, 1000)) {
                    "Fixture install failed: $mode"
                }
                installed = true
            }
            val actual = root.scanFileTreeStrict(destination)
            check(actual.ok) { "Restored fixture scan failed: ${actual.error}" }
            val expectedRecords = legacy.entries.associate { it.path to record(it) }
            val actualRecords = actual.entries.associate { it.path to record(it) }
            val differences = (expectedRecords.keys + actualRecords.keys).sorted().filter {
                expectedRecords[it]?.toString() != actualRecords[it]?.toString()
            }
            check(differences.isEmpty()) { "Restore differs: mode=$mode paths=${differences.take(10)} expected=${differences.take(3).map { expectedRecords[it] }} actual=${differences.take(3).map { actualRecords[it] }}" }
            check(root.finishSnapshotInstall(stage, rollbackExpected == null)) { "Fixture finish failed: $mode" }
            installed = false
            var rollbackEntries: List<SnapshotEntryParcelable> = emptyList()
            if (rollbackExpected != null) {
                val rolledBack = root.scanFileTreeStrict(destination)
                check(rolledBack.ok) { "Rolled back fixture scan failed: ${rolledBack.error}" }
                val expected = rollbackExpected.associate { it.path to record(it).toString() }
                val observed = rolledBack.entries.associate { it.path to record(it).toString() }
                val changed = (expected.keys + observed.keys).filter { expected[it] != observed[it] }
                check(changed.isEmpty()) { "Dirty merge rollback changed original tree: paths=${changed.take(10)}" }
                rollbackEntries = rolledBack.entries
            }
            return JSONObject().put("mode", if (rollbackExpected == null) mode else "dirty-rollback").put("ok", true)
                .put("rollbackOriginalTreeRestored", rollbackExpected != null).put("comparedEntries", actual.entries.size)
                .put("rollbackEntries", JSONArray(rollbackEntries.sortedBy { it.path }.map(::record)))
                .put("entries", JSONArray(actual.entries.sortedBy { it.path }.map(::record)))
        } finally {
            if (installed) check(root.finishSnapshotInstall(stage, false)) { "Fixture rollback failed: $stage" }
            check(root.deletePathStrict(stage)) { "Fixture cleanup failed: $stage" }
        }
    }

    private suspend fun withDescriptor(write: (OutputStream) -> Unit, use: suspend (ParcelFileDescriptor) -> Unit) {
        val file = File.createTempFile("symlink-root-", ".tmp", cacheDir)
        try {
            file.outputStream().use(write)
            ParcelFileDescriptor.open(file, ParcelFileDescriptor.MODE_READ_ONLY).use { use(it) }
        } finally { file.delete() }
    }
    private fun digest(algorithm: String, bytes: ByteArray) = MessageDigest.getInstance(algorithm).digest(bytes).joinToString("") { "%02x".format(it.toInt() and 255) }
    private fun kind(type: Int) = when (type) {
        SnapshotEntryParcelable.TYPE_FILE -> Chain.EntryType.FILE
        SnapshotEntryParcelable.TYPE_DIR -> Chain.EntryType.DIR
        SnapshotEntryParcelable.TYPE_SYMLINK -> Chain.EntryType.SYMLINK
        else -> error("Invalid fixture entry type: actual=$type")
    }
    private fun record(entry: Chain.SnapshotEntry) = record(SnapshotEntryParcelable(entry.path,
        when (entry.type) {
            Chain.EntryType.FILE -> SnapshotEntryParcelable.TYPE_FILE
            Chain.EntryType.DIR -> SnapshotEntryParcelable.TYPE_DIR
            Chain.EntryType.SYMLINK -> SnapshotEntryParcelable.TYPE_SYMLINK
        },
        entry.size, entry.mtime, entry.mode, entry.uid, entry.gid, entry.symlinkTarget, entry.contentSha256))
    private fun record(entry: SnapshotEntryParcelable) = JSONObject().put("path", entry.path).put("type", entry.type)
        .put("size", if (entry.type == SnapshotEntryParcelable.TYPE_FILE) entry.size else JSONObject.NULL)
        .put("sha256", entry.contentSha256 ?: JSONObject.NULL).put("target", entry.symlinkTarget ?: JSONObject.NULL)
        .put("mode", entry.mode).put("uid", entry.uid).put("gid", entry.gid).put("mtime", entry.mtime)

    companion object {
        private const val LOCAL = "/data/local/tmp/codex-symlinkfix"
        private const val PKG = "com.codex.symlinktest"
    }
}
