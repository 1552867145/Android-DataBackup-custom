package com.databackup.version

import android.content.pm.ApplicationInfo
import android.os.Bundle
import android.os.ParcelFileDescriptor
import android.util.Log
import android.widget.TextView
import androidx.appcompat.app.AppCompatActivity
import androidx.lifecycle.lifecycleScope
import com.xayah.core.model.CloudType
import com.xayah.core.model.DataType
import com.xayah.core.model.database.CloudEntity
import com.xayah.core.model.database.WebDAVExtra
import com.xayah.core.network.client.WebDAVClientImpl
import com.xayah.core.rootservice.parcelables.SnapshotEntryParcelable
import com.xayah.core.rootservice.service.RemoteRootService
import com.xayah.core.service.util.PackageSnapshotReplay
import com.xayah.core.util.FileSnapshotChainUtil as Chain
import com.xayah.core.util.PackageLogicalSnapshot as Logical
import com.xayah.core.util.PackageLogicalSnapshotStore
import com.xayah.core.util.PackageMaintenanceGate
import com.xayah.core.util.SnapshotCommitCoordinator
import com.xayah.core.util.SnapshotTar
import dagger.hilt.android.AndroidEntryPoint
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.json.JSONArray
import org.json.JSONObject
import java.io.File
import java.io.OutputStream
import java.util.UUID
import javax.inject.Inject
import kotlin.coroutines.coroutineContext

/** ADB-only acceptance fixture. This source set and its exported Activity are absent from release. */
@AndroidEntryPoint
class Phase3RestoreDiagnosticsActivity : AppCompatActivity() {
    @Inject lateinit var root: RemoteRootService

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        val mode = intent.getStringExtra("mode") ?: "v2"
        val view = TextView(this).apply { text = "Phase 3 isolated restore: $mode" }
        setContentView(view)
        lifecycleScope.launch {
            val result = withContext(Dispatchers.IO) {
                try {
                    require(applicationInfo.flags and ApplicationInfo.FLAG_DEBUGGABLE != 0)
                    require(mode in setOf("v1", "v2", "daily-v2")) { "mode must be v1, v2 or daily-v2" }
                    PackageMaintenanceGate.acquire(cacheDir, "phase3 isolated Root operation $mode").use {
                        if (mode == "daily-v2") dailyFixture() else restoreFixture(mode)
                    }
                } catch (failure: Exception) {
                    JSONObject().put("ok", false).put("mode", mode).put("error", failure.stackTraceToString())
                }.also { report ->
                    val directory = File(filesDir, "phase3-diagnostics")
                    check(directory.isDirectory || directory.mkdirs())
                    File(directory, "result-$mode.json").writeText(report.toString(2), Charsets.UTF_8)
                    File(directory, "result.json").writeText(report.toString(2), Charsets.UTF_8)
                }
            }
            view.text = result.toString(2)
            Log.i("Phase3Diagnostics", result.toString())
            finish()
        }
    }

    /** Metadata-only daily backup regression. Archive changes are rejected by this test entry. */
    private suspend fun dailyFixture(): JSONObject {
        val client = WebDAVClientImpl(CloudEntity("phase3 diagnostics", CloudType.WEBDAV, ENDPOINT,
            "codex", "codex-test", REMOTE, "", false), WebDAVExtra(false))
        client.connect()
        val transfers = client.measureTransfers()
        try {
            client.rebaseStore(REMOTE, true).requireIsolation()
            val directory = Chain.packagesRoot(REMOTE, PKG, 0)
            val coordinator = SnapshotCommitCoordinator(client, directory)
            val logicalStore = PackageLogicalSnapshotStore(client, directory)
            val head = requireNotNull(coordinator.readHead())
            val rep = requireNotNull(head.representations[DataType.PACKAGE_USER.type])
            val previous = requireNotNull(logicalStore.readRepresentation(rep))
            require(previous.archivePrefix == PKG && previous.dataType == DataType.PACKAGE_USER.type &&
                previous.snapshotId == head.snapshots[DataType.PACKAGE_USER.type])
            val destination = "$LOCAL_ROOT/v2/$PKG"
            val scan = root.scanFileTreeStrictWithFilters(destination, emptyList(), emptyList(), previous.entries)
            check(scan.ok) { "Daily fixture scan failed: ${scan.error}" }
            val entries = scan.entries.map { entry ->
                Chain.SnapshotEntry(entry.path, when (entry.type) {
                    SnapshotEntryParcelable.TYPE_FILE -> Chain.EntryType.FILE
                    SnapshotEntryParcelable.TYPE_DIR -> Chain.EntryType.DIR
                    SnapshotEntryParcelable.TYPE_SYMLINK -> Chain.EntryType.SYMLINK
                    else -> error("Unsupported daily fixture type")
                }, entry.size, entry.mtime, entry.mode, entry.uid, entry.gid, entry.symlinkTarget,
                    entry.contentSha256, entry.dev, entry.inode, entry.mtimeNanos)
            }
            val diff = Chain.diff(previous.entries, entries)
            require(diff.packedEntries.none { it.type == Chain.EntryType.FILE }) {
                "Daily diagnostic rejects changed archive content; zero object GET/PUT"
            }
            val unchanged = entries == previous.entries
            val current = if (unchanged) {
                logicalStore.verifyBackupMetadata(previous)
                previous
            } else {
                val build = Logical.advance(previous, entries, UUID.randomUUID().toString(), UUID.randomUUID().toString(),
                    System.currentTimeMillis(), null, null)
                val job = coroutineContext
                logicalStore.commitAdvance(build, emptyMap(), head, previous) { job.ensureActive() }
                build.manifest
            }
            // A restored tree has fresh inodes. The first metadata refresh records them; this
            // second real Root scan proves the next backup reuses the manifest hashes.
            val repeated = root.scanFileTreeStrictWithFilters(destination, emptyList(), emptyList(), current.entries)
            check(repeated.ok && repeated.hashedBytes == 0L) { "Repeated daily scan did not reuse file hashes: ${repeated.error}" }
            check(current.entries.sortedBy { it.path }.map { record(it).toString() } ==
                repeated.entries.sortedBy { it.path }.map { record(it).toString() }) { "Daily fixture changed during metadata publication" }
            logicalStore.verifyBackupMetadata(current)
            val summary = transfers()
            check("objectGET=0 " in summary && "objectPUT=0 " in summary) { "Daily diagnostic transferred archive content: $summary" }
            return JSONObject().put("ok", true).put("mode", "daily-v2").put("unchanged", unchanged)
                .put("snapshotId", current.snapshotId).put("representationId", current.representationId)
                .put("scanHashBytes", scan.hashedBytes).put("reusedFiles", scan.reusedFiles)
                .put("repeatScanHashBytes", repeated.hashedBytes).put("repeatReusedFiles", repeated.reusedFiles)
                .put("objectsDownloadedBytes", 0).put("objectsUploadedBytes", 0).put("transfers", summary)
                .put("comparedEntries", repeated.entries.size).put("entries", JSONArray(repeated.entries.sortedBy { it.path }.map(::record)))
        } finally { client.disconnect() }
    }

    private suspend fun restoreFixture(mode: String): JSONObject {
        val client = WebDAVClientImpl(CloudEntity("phase3 diagnostics", CloudType.WEBDAV, ENDPOINT,
            "codex", "codex-test", REMOTE, "", false), WebDAVExtra(false))
        client.connect()
        val transfers = client.measureTransfers()
        try {
            client.rebaseStore(REMOTE, true).requireIsolation()
            val rootDir = Chain.packagesRoot(REMOTE, PKG, 0)
            val coordinator = SnapshotCommitCoordinator(client, rootDir)
            val logicalStore = PackageLogicalSnapshotStore(client, rootDir)
            val logical = if (mode == "v2") {
                val head = requireNotNull(coordinator.readHead()) { "Missing fixture head" }
                val rep = requireNotNull(head.representations[DataType.PACKAGE_USER.type]) { "Head has no logical representation" }
                requireNotNull(logicalStore.readRepresentation(rep)).also {
                    require(head.snapshots[DataType.PACKAGE_USER.type] == it.snapshotId)
                }
            } else null
            val legacy = if (mode == "v1") requireNotNull(coordinator.readManifest("s2")) { "Missing fixture s2" } else null
            val entries = logical?.entries ?: requireNotNull(legacy).entries
            val compression = logical?.compressionType ?: requireNotNull(legacy).compressionType
            val manifestText = logical?.let(Logical::serializeManifest) ?: Chain.serializeManifest(requireNotNull(legacy))
            require((logical?.archivePrefix ?: legacy?.archivePrefix) == PKG)
            require((logical?.dataType ?: legacy?.dataType) == DataType.PACKAGE_USER.type)
            require(entries.all { it.uid >= 0 && it.gid >= 0 }) { "Fixture must contain explicit ownership" }
            val parent = "$LOCAL_ROOT/$mode"
            val destination = "$parent/$PKG"
            check(root.mkdirsStrict(parent)) { "Cannot create fixed fixture destination" }
            val stage = "$parent/.databackup-${UUID.randomUUID()}"
            check(root.createSnapshotStage(stage))
            var installed = false
            var preserveStage = false
            var objectBytes = 0L
            try {
                val consume: suspend (Chain.SnapshotObject, List<SnapshotTar.Member>) -> Unit = { obj, members ->
                    withDescriptor({ SnapshotTar.writePlan(it, members) }) { plan -> extract(coordinator, obj, compression, stage, plan) }
                    objectBytes = Math.addExact(objectBytes, obj.totalSize)
                }
                if (logical != null) PackageSnapshotReplay.replay(logical, DataType.PACKAGE_USER, PKG, logicalStore::readCatalog, consume = consume)
                else PackageSnapshotReplay.replay(requireNotNull(legacy), DataType.PACKAGE_USER, PKG, coordinator::readManifest, consume = consume)
                coroutineContext.ensureActive()
                val actual = withContext(NonCancellable) {
                    withDescriptor({ it.write(manifestText.toByteArray(Charsets.UTF_8)) }) { fd ->
                        preserveStage = true
                        check(root.installSnapshotTree(stage, destination, fd, true, emptyList(), 1000, 1000))
                        installed = true
                    }
                    // Product restore maps ownership to the installed app. This isolated fixture
                    // reapplies recorded ownership through the same Root metadata service.
                    check(root.applySnapshotMetadata(entries.map { entry ->
                        SnapshotEntryParcelable("$destination/${entry.path}", kind(entry.type), entry.size, entry.mtime,
                            entry.mode, entry.uid, entry.gid, entry.symlinkTarget, entry.contentSha256)
                    })) { "Fixture metadata restore failed" }
                    val scanned = root.scanFileTreeStrict(destination)
                    check(scanned.ok) { "Fixture scan failed: ${scanned.error}" }
                    val expected = entries.associate { it.path to record(it) }
                    val observed = scanned.entries.associate { it.path to record(it) }
                    val differences = (expected.keys + observed.keys).sorted().filter { expected[it]?.toString() != observed[it]?.toString() }
                    check(differences.isEmpty()) { "Per-file mismatch: ${differences.take(20)} expected=${differences.take(3).map { expected[it] }} actual=${differences.take(3).map { observed[it] }}" }
                    check(root.finishSnapshotInstall(stage, true))
                    installed = false
                    preserveStage = false
                    scanned.entries
                }
                return JSONObject().put("ok", true).put("mode", mode).put("snapshotId", logical?.snapshotId ?: legacy?.snapshotId)
                    .put("representationId", logical?.representationId ?: JSONObject.NULL).put("destination", destination)
                    .put("objectsDownloadedBytes", objectBytes).put("transfers", transfers()).put("comparedEntries", actual.size)
                    .put("entries", JSONArray(actual.sortedBy { it.path }.map(::record)))
            } finally {
                withContext(NonCancellable) {
                    if (installed) {
                        check(root.finishSnapshotInstall(stage, false)) { "Fixture rollback failed: $stage" }
                        preserveStage = false
                    }
                    if (!preserveStage) check(root.deletePathStrict(stage)) { "Fixture stage cleanup failed: $stage" }
                }
            }
        } finally { client.disconnect() }
    }

    private fun kind(type: Chain.EntryType) = when (type) {
        Chain.EntryType.FILE -> SnapshotEntryParcelable.TYPE_FILE
        Chain.EntryType.DIR -> SnapshotEntryParcelable.TYPE_DIR
        Chain.EntryType.SYMLINK -> SnapshotEntryParcelable.TYPE_SYMLINK
    }
    private fun record(entry: Chain.SnapshotEntry) = record(SnapshotEntryParcelable(entry.path, kind(entry.type), entry.size,
        entry.mtime, entry.mode, entry.uid, entry.gid, entry.symlinkTarget, entry.contentSha256))
    private fun record(entry: SnapshotEntryParcelable) = JSONObject().put("path", entry.path).put("type", entry.type)
        .put("size", if (entry.type == SnapshotEntryParcelable.TYPE_FILE) entry.size else JSONObject.NULL)
        .put("sha256", entry.contentSha256 ?: JSONObject.NULL).put("link", entry.symlinkTarget ?: JSONObject.NULL)
        .put("mode", entry.mode).put("uid", entry.uid).put("gid", entry.gid).put("mtime", entry.mtime)

    private suspend fun withDescriptor(write: (OutputStream) -> Unit, use: suspend (ParcelFileDescriptor) -> Unit) {
        val file = File.createTempFile("phase3-root", ".tmp", cacheDir)
        try {
            file.outputStream().use(write)
            ParcelFileDescriptor.open(file, ParcelFileDescriptor.MODE_READ_ONLY).use { use(it) }
        } finally { file.delete() }
    }
    private suspend fun extract(coordinator: SnapshotCommitCoordinator, obj: Chain.SnapshotObject, compression: String,
        stage: String, plan: ParcelFileDescriptor) = coroutineScope {
        val (input, output) = ParcelFileDescriptor.createPipe()
        val reader = async(Dispatchers.IO) {
            input.use { check(root.extractSnapshotStream(it, plan, stage, compression)) { "Invalid fixture archive" } }
        }
        try {
            val job = coroutineContext
            ParcelFileDescriptor.AutoCloseOutputStream(output).use { sink ->
                coordinator.verifyObjectRemote(obj, compression, sink) { _, _ -> job.ensureActive() }
            }
            reader.await()
        } finally { input.close(); output.close() }
    }
    companion object {
        private const val ENDPOINT = "http://127.0.0.1:57932/dav"
        private const val REMOTE = "codex-phase3-isolated"
        private const val PKG = "com.codex.phase3test"
        private const val LOCAL_ROOT = "/data/local/tmp/codex-phase3"
    }
}
