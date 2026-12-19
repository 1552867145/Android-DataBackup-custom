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
import com.xayah.core.util.PackageGcCoordinator
import com.xayah.core.util.PackageLogicalSnapshot as Logical
import com.xayah.core.util.PackageLogicalSnapshotStore
import com.xayah.core.util.PackageMaintenanceGate
import com.xayah.core.util.PackageMaintenancePreview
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

/** Debug only, fixed loopback fixture. Execution requires a prior preview and matching confirmation. */
@AndroidEntryPoint
class Phase4GcDiagnosticsActivity : AppCompatActivity() {
    @Inject lateinit var root: RemoteRootService

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        val mode = intent.getStringExtra("mode") ?: "preview-quarantine"
        val view = TextView(this).apply { text = "Phase 4 isolated GC: $mode" }
        setContentView(view)
        lifecycleScope.launch {
            val result = withContext(Dispatchers.IO) {
                try {
                    require(applicationInfo.flags and ApplicationInfo.FLAG_DEBUGGABLE != 0)
                    require(mode in MODES) { "Unsupported fixed fixture mode" }
                    PackageMaintenanceGate.acquire(cacheDir, "phase4 isolated GC/Root $mode").use {
                        if (mode.startsWith("restore-")) restoreFixture(mode) else gcFixture(mode)
                    }
                } catch (failure: Exception) {
                    JSONObject().put("ok", false).put("mode", mode).put("error", failure.stackTraceToString())
                }.also { report ->
                    val directory = File(filesDir, "phase4-diagnostics")
                    check(directory.isDirectory || directory.mkdirs())
                    File(directory, "result-$mode.json").writeText(report.toString(2), Charsets.UTF_8)
                    File(directory, "result.json").writeText(report.toString(2), Charsets.UTF_8)
                }
            }
            view.text = result.toString(2)
            Log.i("Phase4Diagnostics", result.toString())
            finish()
        }
    }

    private fun client() = WebDAVClientImpl(CloudEntity("phase4 diagnostics", CloudType.WEBDAV, ENDPOINT,
        "codex", "codex-test", REMOTE, "", false), WebDAVExtra(false))

    private suspend fun gcFixture(mode: String): JSONObject {
        if (mode.startsWith("preview-")) { pending = null; pendingMode = null }
        val client = client()
        client.connect()
        val transfers = client.measureTransfers()
        try {
            val writer = client.gcStore(REMOTE, true)
            writer.requireIsolation()
            val action = if (mode.endsWith("sweep")) PackageGcCoordinator.Action.SWEEP else PackageGcCoordinator.Action.QUARANTINE
            val reactivation = mode.endsWith("reactivate")
            val protected = setOf("shared-history") + if (reactivation) setOf("retire-only") else emptySet()
            val request = PackageGcCoordinator.Request(PackageMaintenancePreview.Request(remote = REMOTE,
                packageName = PKG, userId = 0, keepLatest = 1, protectedSnapshotIds = protected,
                capability = PackageMaintenancePreview.Capability.VERIFIED,
                triggerReason = "ADB fixed isolation ${mode.removePrefix("preview-")}"), graceMillis = 30_000L)
            val job = coroutineContext
            val coordinator = PackageGcCoordinator(writer, { job.ensureActive() })
            if (mode.startsWith("preview-")) {
                val plan = coordinator.prepare(request, action)
                pending = plan.takeIf { it.complete && it.executionAllowed }
                pendingMode = mode.removePrefix("preview-")
                val summary = transfers()
                check("objectGET=0 " in summary && "objectPUT=0 " in summary) { "GC preview transferred object content: $summary" }
                return JSONObject().put("ok", plan.complete).put("mode", mode).put("planId", plan.planId)
                    .put("complete", plan.complete).put("executionAllowed", plan.executionAllowed)
                    .put("report", plan.renderText()).put("plan", planSummary(plan)).put("transfers", summary)
                    .put("objectsDownloadedBytes", 0).put("objectsUploadedBytes", 0)
            }
            val plan = requireNotNull(pending) { "Fresh preview required; a killed process has no executable cached plan" }
            require(pendingMode == mode && plan.action == action && plan.request == request) { "Execution mode/request differs from preview" }
            require(intent.getStringExtra("planId") == plan.planId && intent.getStringExtra("confirmation") == plan.planId.takeLast(8)) {
                "Execution requires the full preview plan ID and its last 8 characters as a second confirmation"
            }
            pending = null; pendingMode = null
            val result = coordinator.execute(plan, writer)
            val summary = transfers()
            check("objectGET=0 " in summary && "objectPUT=0 " in summary) { "GC execution transferred object content: $summary" }
            return JSONObject().put("ok", result.status in setOf("COMMITTED", "ALREADY_COMMITTED"))
                .put("mode", mode).put("planId", plan.planId).put("status", result.status).put("report", result.renderText())
                .put("result", resultSummary(result)).put("transfers", summary)
                .put("objectsDownloadedBytes", 0).put("objectsUploadedBytes", 0)
        } finally { client.disconnect() }
    }

    private fun objectSummary(record: PackageGcCoordinator.ObjectRecord) = JSONObject()
        .put("objectId", record.objectId).put("size", record.size).put("markedAt", record.markedAt)
        .put("purgeAfter", record.purgeAfter).put("planId", record.planId).put("status", record.status)
        .put("deletedFiles", JSONArray(record.deletedFiles.sorted())).put("deletingPath", record.deletingPath ?: JSONObject.NULL)
        .put("files", JSONArray(record.files.map { JSONObject().put("path", it.path).put("size", it.size).put("kind", it.kind) }))

    private fun planSummary(plan: PackageGcCoordinator.Plan) = JSONObject()
        .put("planId", plan.planId).put("action", plan.action.name).put("scope", plan.scope).put("createdAt", plan.createdAt)
        .put("complete", plan.complete).put("executionAllowed", plan.executionAllowed).put("graphDigest", plan.graphDigest)
        .put("retainedSnapshotIds", JSONArray(plan.retainedSnapshotIds.sorted()))
        .put("retirementSnapshotIds", JSONArray(plan.retirementSnapshotIds.sorted()))
        .put("retirementVersionDirs", JSONArray(plan.retirementVersionDirs.sorted()))
        .put("blockedRetirementSnapshotIds", JSONArray(plan.blockedRetirementSnapshotIds.sorted()))
        .put("quarantine", JSONArray(plan.quarantine.map(::objectSummary))).put("purge", JSONArray(plan.purge.map(::objectSummary)))
        .put("cancelledObjectIds", JSONArray(plan.cancelledObjectIds.sorted())).put("unknownObjects", JSONArray(plan.unknownObjects.sorted()))
        .put("referenceSnapshotCount", plan.referenceSnapshotCount).put("retainedObjectCount", plan.retainedObjects.size)
        .put("headCount", plan.headCount).put("protectedSnapshotCount", plan.protectedSnapshotCount)
        .put("directoriesCompared", plan.directoriesCompared).put("estimatedReleaseBytes", plan.estimatedReleaseBytes)
        .put("metadataDownloadBytes", plan.metadataDownloadBytes).put("metadataReads", plan.metadataReads)
        .put("graceMillis", plan.request.graceMillis).put("blockedReasons", JSONArray(plan.blockedReasons))

    private fun resultSummary(result: PackageGcCoordinator.Result) = JSONObject()
        .put("planId", result.planId).put("status", result.status).put("quarantinedObjects", result.quarantinedObjects)
        .put("deletedObjects", result.deletedObjects).put("deletedFiles", result.deletedFiles).put("cancelledObjects", result.cancelledObjects)
        .put("retiredSnapshots", result.retiredSnapshots).put("retiredVersions", result.retiredVersions)
        .put("metadataUploadedBytes", result.metadataUploadedBytes).put("metadataDownloadedBytes", result.metadataDownloadedBytes)
        .put("failures", JSONArray(result.failures))

    /** Restore is a separate acceptance step and intentionally downloads only this small fixture. */
    private suspend fun restoreFixture(mode: String): JSONObject {
        val client = client()
        client.connect()
        val transfers = client.measureTransfers()
        try {
            client.gcStore(REMOTE, true).requireIsolation()
            val directory = Chain.packagesRoot(REMOTE, PKG, 0)
            val coordinator = SnapshotCommitCoordinator(client, directory)
            val logicalStore = PackageLogicalSnapshotStore(client, directory)
            val head = requireNotNull(coordinator.readHead()) { "Missing current fixture head" }
            val sid = if (mode == "restore-history") "shared-history" else requireNotNull(head.snapshots[DataType.PACKAGE_USER.type])
            val rep = if (mode == "restore-current") head.representations[DataType.PACKAGE_USER.type] else null
            val logical = rep?.let { requireNotNull(logicalStore.readRepresentation(it)).also { m -> require(m.snapshotId == sid) } }
            val legacy = if (logical == null) requireNotNull(coordinator.readManifest(sid)) { "Missing retained legacy fixture $sid" } else null
            val entries = logical?.entries ?: requireNotNull(legacy).entries
            val compression = logical?.compressionType ?: requireNotNull(legacy).compressionType
            val manifestText = logical?.let(Logical::serializeManifest) ?: Chain.serializeManifest(requireNotNull(legacy))
            require((logical?.archivePrefix ?: legacy?.archivePrefix) == PKG &&
                (logical?.dataType ?: legacy?.dataType) == DataType.PACKAGE_USER.type && entries.all { it.uid >= 0 && it.gid >= 0 })
            val parent = "$LOCAL_ROOT/$mode"
            val destination = "$parent/$PKG"
            check(root.mkdirsStrict(parent))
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
                    check(root.applySnapshotMetadata(entries.map { entry -> SnapshotEntryParcelable("$destination/${entry.path}",
                        kind(entry.type), entry.size, entry.mtime, entry.mode, entry.uid, entry.gid, entry.symlinkTarget, entry.contentSha256) }))
                    val scanned = root.scanFileTreeStrict(destination)
                    check(scanned.ok) { "Fixture scan failed: ${scanned.error}" }
                    val expected = entries.associate { it.path to record(it).toString() }
                    val observed = scanned.entries.associate { it.path to record(it).toString() }
                    val differences = (expected.keys + observed.keys).sorted().filter { expected[it] != observed[it] }
                    check(differences.isEmpty()) { "Per-file mismatch: ${differences.take(20)}" }
                    check(root.finishSnapshotInstall(stage, true))
                    installed = false; preserveStage = false
                    scanned.entries
                }
                return JSONObject().put("ok", true).put("mode", mode).put("snapshotId", sid)
                    .put("representationId", rep ?: JSONObject.NULL).put("destination", destination)
                    .put("objectsDownloadedBytes", objectBytes).put("transfers", transfers()).put("comparedEntries", actual.size)
                    .put("entries", JSONArray(actual.sortedBy { it.path }.map(::record)))
            } finally {
                withContext(NonCancellable) {
                    if (installed) { check(root.finishSnapshotInstall(stage, false)); preserveStage = false }
                    if (!preserveStage) check(root.deletePathStrict(stage))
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
        val file = File.createTempFile("phase4-root", ".tmp", cacheDir)
        try { file.outputStream().use(write); ParcelFileDescriptor.open(file, ParcelFileDescriptor.MODE_READ_ONLY).use { use(it) } }
        finally { file.delete() }
    }
    private suspend fun extract(coordinator: SnapshotCommitCoordinator, obj: Chain.SnapshotObject, compression: String,
        stage: String, plan: ParcelFileDescriptor) = coroutineScope {
        val (input, output) = ParcelFileDescriptor.createPipe()
        val reader = async(Dispatchers.IO) { input.use { check(root.extractSnapshotStream(it, plan, stage, compression)) } }
        try {
            val job = coroutineContext
            ParcelFileDescriptor.AutoCloseOutputStream(output).use { sink -> coordinator.verifyObjectRemote(obj, compression, sink) { _, _ -> job.ensureActive() } }
            reader.await()
        } finally { input.close(); output.close() }
    }

    companion object {
        private const val ENDPOINT = "http://127.0.0.1:57933/dav"
        private const val REMOTE = "codex-phase4-isolated"
        private const val PKG = "com.codex.phase4test"
        private const val LOCAL_ROOT = "/data/local/tmp/codex-phase4"
        private val MODES = setOf("preview-quarantine", "preview-sweep", "preview-reactivate", "quarantine", "sweep", "reactivate", "restore-current", "restore-history")
        private var pending: PackageGcCoordinator.Plan? = null
        private var pendingMode: String? = null
    }
}
