package com.xayah.core.service.util

import android.os.ParcelFileDescriptor
import com.xayah.core.data.util.srcDir
import com.xayah.core.datastore.readCloudSplitSize
import com.xayah.core.datastore.readSnapshotStrict
import com.xayah.core.datastore.readCompressionLevel
import com.xayah.core.datastore.readCompressionThreads
import com.xayah.core.model.DataType
import com.xayah.core.model.OperationState
import com.xayah.core.model.database.PackageEntity
import com.xayah.core.model.database.TaskDetailPackageEntity
import com.xayah.core.model.util.getCompressPara
import com.xayah.core.rootservice.parcelables.SnapshotEntryParcelable
import com.xayah.core.rootservice.service.RemoteRootService
import com.xayah.core.util.FileSnapshotChainUtil as Chain
import com.xayah.core.util.PackageLogicalSnapshot as Logical
import com.xayah.core.util.PackageLogicalSnapshotStore
import com.xayah.core.util.SnapshotCommitCoordinator
import com.xayah.core.util.SnapshotRemoteStore
import com.xayah.core.util.SplitUtil
import com.xayah.core.util.SymbolUtil.shellQuote
import com.xayah.core.util.command.BaseUtil
import com.xayah.core.util.SnapshotTar
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.withContext
import java.io.File
import java.util.UUID
import javax.inject.Inject
import kotlin.coroutines.coroutineContext

internal class PackagesSnapshotBackupUtil @Inject constructor(
    private val root: RemoteRootService,
    private val backup: PackagesBackupUtil,
) {
    private class Stats {
        var hashed = 0L
        var reused = 0
        override fun toString() = "scanHashBytes=$hashed reusedFiles=$reused"
    }

    // The preserve decision precedes the per-type backup. Share its immutable manifest and
    // hashes only inside this one package operation. Always re-stat after the preserve step.
    private data class Prepared(
        val previous: Chain.SnapshotManifest?,
        val logical: Logical.Manifest?,
        val entries: List<Chain.SnapshotEntry>?,
        val stats: Stats,
    )
    private val preflight = mutableMapOf<DataType, Prepared>()
    fun clearPreflight() = preflight.clear()

    private suspend fun scan(
        src: String, type: DataType, prior: List<Chain.SnapshotEntry>?, strict: Boolean, stats: Stats,
    ): List<Chain.SnapshotEntry>? {
        val rules = PackagesSnapshotRules.forType(type)
        val scan = root.scanFileTreeStrictWithFilters(src, rules.roots, rules.patterns,
            if (strict) emptyList() else prior.orEmpty())
        stats.hashed += scan.hashedBytes
        stats.reused += scan.reusedFiles
        coroutineContext.ensureActive()
        if (!scan.ok && scan.error == "SNAPSHOT_ROOT_MISSING" && type != DataType.PACKAGE_USER) return null
        check(scan.ok) { "Cannot scan $src: ${scan.error}" }
        return toSnapshotEntries(scan.entries)
    }

    // Only used by the preserve guard. A failed scan must not rotate the last good version.
    suspend fun allUnchanged(store: SnapshotRemoteStore, remote: String, p: PackageEntity): Boolean = with(backup) {
        val rootDir = Chain.packagesRoot(remote, p.packageName, p.userId)
        val coordinator = SnapshotCommitCoordinator(store, rootDir)
        val logicalStore = PackageLogicalSnapshotStore(store, rootDir)
        val head = coordinator.readHead()
        val strict = context.readSnapshotStrict().first()
        for (type in listOf(DataType.PACKAGE_USER, DataType.PACKAGE_USER_DE, DataType.PACKAGE_DATA,
            DataType.PACKAGE_OBB, DataType.PACKAGE_MEDIA)) {
            if (!p.getDataSelected(type)) continue
            val id = head?.snapshots?.get(type.type)
            val logical = head?.representations?.get(type.type)?.let {
                requireNotNull(logicalStore.readRepresentation(it)) { "Missing representation: $it" }.also { manifest ->
                    require(manifest.snapshotId == id) { "Representation snapshot mismatch" }
                    PackageSnapshotPlan.validate(manifest, type, p.packageName)
                }
            }
            val previous = if (logical == null) id?.let { coordinator.readManifest(it) ?: error("Missing snapshot: $it") } else null
            if (previous != null) PackageSnapshotPlan.validate(previous, type, p.packageName)
            val stats = Stats()
            if (previous == null && logical == null && type == DataType.PACKAGE_USER) return false
            val entries = scan("${type.srcDir(p.userId)}/${p.packageName}", type, logical?.entries ?: previous?.entries, strict, stats)
            preflight[type] = Prepared(previous, logical, entries, stats)
            if (entries == null) continue
            if (logical != null) {
                if (logical.compressionType != p.indexInfo.compressionType.name ||
                    !PackageSnapshotPlan.createLogical(logical, entries, type, p.packageName).unchanged) return false
                continue
            }
            if (previous == null) return false
            if (!PackageSnapshotPlan.create(previous, entries, type, p.packageName, p.indexInfo.compressionType.name).unchanged) {
                return false
            }
        }
        true
    }

    private suspend fun pack(
        dir: File, src: String, p: PackageEntity, type: DataType,
        files: List<Chain.SnapshotEntry>, objectId: String,
    ): SnapshotCommitCoordinator.UploadObject {
        val context = backup.context
        val ct = p.indexInfo.compressionType
        val archive = File(dir, "${type.type}.${ct.suffix}")
        val list = File(dir, "paths")
        // Never expand source names in the shell. --null handles leading dashes, spaces and newlines.
        list.outputStream().buffered().use { out ->
            for (entry in files) {
                out.write(entry.path.toByteArray())
                out.write(0)
            }
        }
        val compressor = ct.getCompressPara(context.readCompressionLevel().first(), context.readCompressionThreads().first())
        val pipe = if (compressor.isEmpty()) "" else "| $compressor"
        // The empty list still produces a valid tar for an empty base. Fail on ANY nonzero tar exit.
        val result = BaseUtil.execute(
            "tar --format=gnu --hard-dereference --no-recursion -cf - -C", shellQuote(src),
            "--null -T", shellQuote(list.path), pipe, ">", shellQuote(archive.path),
        )
        check(result.isSuccess) { "Snapshot tar failed (${result.code}): ${result.outString.take(500)}" }
        // Validate the exact member list and payload hashes. A transient source change can escape
        // even the two tree scans if an app changes a file and then changes it back during tar.
        SnapshotTar.writePlan(list.outputStream(), files.map {
            SnapshotTar.Member(it.path, it.size, requireNotNull(it.contentSha256), null)
        })
        ParcelFileDescriptor.open(archive, ParcelFileDescriptor.MODE_READ_ONLY).use { input ->
            ParcelFileDescriptor.open(list, ParcelFileDescriptor.MODE_READ_ONLY).use { expected ->
                check(root.extractSnapshotStream(input, expected, "", ct.name)) { "Snapshot archive verification failed" }
            }
        }
        val threshold = context.readCloudSplitSize().first().bytes
        val paths = if (SplitUtil.shouldSplit(archive.length(), threshold)) {
            val split = SplitUtil.split(archive.path, threshold)
            check(split.isSuccess) { "Split failed: ${split.outString.take(500)}" }
            SplitUtil.listParts(archive.path)
        } else listOf(archive.path)
        val plan = SplitUtil.validateArchivePlan(archive, paths, threshold)
        return SnapshotCommitCoordinator.UploadObject(
            Chain.SnapshotObject(objectId, archive.name, plan.md5, plan.totalSize, plan.parts),
            plan.partFiles.associateBy { it.name }, plan.sidecarText,
        )
    }

    suspend fun backup(
        store: SnapshotRemoteStore, remote: String, p: PackageEntity, type: DataType, task: TaskDetailPackageEntity,
    ) = withContext(Dispatchers.IO) {
        with(backup) {
            val id = UUID.randomUUID().toString()
            val staging = File(context.cacheDir, "snapshot_$id")
            try {
                if (!p.getDataSelected(type)) {
                    task.updateInfo(type, OperationState.SKIP)
                    return@withContext
                }
                task.updateInfo(type, OperationState.PROCESSING, content = "SHA-256")
                val rootDir = Chain.packagesRoot(remote, p.packageName, p.userId)
                val coordinator = SnapshotCommitCoordinator(store, rootDir)
                val logicalStore = PackageLogicalSnapshotStore(store, rootDir)
                val cached = preflight.remove(type)
                val head = coordinator.readHead()
                val headId = head?.snapshots?.get(type.type)
                val representationId = head?.representations?.get(type.type)
                val logical = representationId?.let {
                    cached?.logical?.takeIf { manifest -> manifest.representationId == it && manifest.snapshotId == headId }
                        ?: requireNotNull(logicalStore.readRepresentation(it)) { "Missing representation: $it" }
                }
                if (logical != null) {
                    require(logical.snapshotId == headId) { "Representation snapshot mismatch" }
                    PackageSnapshotPlan.validate(logical, type, p.packageName)
                }
                val previous = if (logical == null) headId?.let { headId ->
                    cached?.previous?.takeIf { it.snapshotId == headId }
                        ?: coordinator.readManifest(headId) ?: error("Missing snapshot: $headId")
                } else null
                if (cached != null) check(cached.previous === previous && cached.logical === logical) { "Snapshot changed after preflight" }
                if (previous != null) PackageSnapshotPlan.validate(previous, type, p.packageName)
                val strict = context.readSnapshotStrict().first()
                val stats = cached?.stats ?: Stats()
                val src = "${type.srcDir(p.userId)}/${p.packageName}"
                val entries = scan(src, type, cached?.entries ?: logical?.entries ?: previous?.entries, strict, stats)
                if (entries == null) {
                    logical?.let { logicalStore.verifyBackupMetadata(it) }
                    previous?.let {
                        PackageSnapshotPlan.validate(it, type, p.packageName)
                        coordinator.verifyBackupMetadata(it)
                    }
                    task.updateInfo(type, OperationState.SKIP, log = "Source missing. Previous snapshot retained.", content = "")
                    return@withContext
                }
                val compression = p.indexInfo.compressionType.name
                val bytes = entries.sumOf { if (it.type == Chain.EntryType.FILE) it.size else 0L }
                if (logical != null && logical.compressionType == compression) {
                    val plan = PackageSnapshotPlan.createLogical(logical, entries, type, p.packageName)
                    if (plan.unchanged) {
                        logicalStore.verifyBackupMetadata(logical)
                        p.setDataBytes(type, bytes)
                        p.setDisplayBytes(type, logical.objects.sumOf { it.totalSize })
                        task.updateInfo(type, OperationState.SKIP, bytes = 0, content = "",
                            log = "Verified unchanged snapshot ${logical.snapshotId} representation=${logical.representationId} objectGetBytes=0 $stats")
                        return@withContext
                    }
                    val upload = if (plan.files.isNotEmpty()) {
                        check(staging.mkdir()) { "Cannot create snapshot staging directory" }
                        task.updateInfo(type, OperationState.PROCESSING, bytes = plan.files.sumOf { it.size }, content = "tar")
                        pack(staging, src, p, type, plan.files, Chain.objectIdForSnapshot(id, "delta"))
                    } else null
                    check(scan(src, type, entries, strict, stats) == entries) { "Source changed during backup. Head unchanged." }
                    val catalog = upload?.let { uploaded -> Logical.MemberCatalog(objectId = uploaded.`object`.objectId, members = plan.files.map {
                        SnapshotTar.Member(it.path, it.size, requireNotNull(it.contentSha256), null)
                    }) }
                    val build = Logical.advance(logical, entries, id, UUID.randomUUID().toString(), System.currentTimeMillis(), upload?.`object`, catalog)
                    val uploads = if (upload == null) emptyMap() else mapOf(upload.`object`.objectId to upload)
                    val uploaded = upload?.`object`?.totalSize ?: 0L
                    task.updateInfo(type, OperationState.UPLOADING, bytes = uploaded, content = "WebDAV")
                    val job = coroutineContext
                    job.ensureActive()
                    logicalStore.commitAdvance(build, uploads, requireNotNull(head), logical) { job.ensureActive() }
                    p.setDataBytes(type, bytes)
                    p.setDisplayBytes(type, build.manifest.objects.sumOf { it.totalSize })
                    task.updateInfo(type, OperationState.DONE, bytes = uploaded, content = "100%",
                        log = "Snapshot $id representation=${build.manifest.representationId} files=${plan.files.size} uploadedBytes=$uploaded historicalObjectGetBytes=0 moves=${plan.moves.size} deleted=${plan.tombstones.size} $stats")
                    return@withContext
                }
                // A user-selected compression change starts an ordinary full v1 backup. The
                // coordinator preserves every other data type's active representation.
                val plan = PackageSnapshotPlan.create(previous, entries, type, p.packageName, compression)
                if (plan.unchanged) {
                    val current = requireNotNull(previous)
                    coordinator.verifyBackupMetadata(current)
                    p.setDataBytes(type, bytes)
                    p.setDisplayBytes(type, current.chainBytes())
                    task.updateInfo(type, OperationState.SKIP, bytes = 0, log = "Verified unchanged snapshot ${current.snapshotId} $stats", content = "")
                    return@withContext
                }
                val isBase = plan.parent == null
                val upload = if (isBase || plan.files.isNotEmpty()) {
                    check(staging.mkdir()) { "Cannot create snapshot staging directory" }
                    task.updateInfo(type, OperationState.PROCESSING, bytes = plan.files.sumOf { it.size }, content = "tar")
                    pack(staging, src, p, type, plan.files, Chain.objectIdForSnapshot(id, if (isBase) "base" else "delta"))
                } else null
                check(scan(src, type, entries, strict, stats) == entries) { "Source changed during backup. Head unchanged." }
                val manifest = plan.manifest(id, type, p.packageName, compression, entries, upload?.`object`)
                val uploads = if (upload == null) emptyMap() else mapOf(upload.`object`.objectId to upload)
                val uploaded = upload?.`object`?.totalSize ?: 0L
                task.updateInfo(type, OperationState.UPLOADING, bytes = uploaded, content = "WebDAV")
                val job = coroutineContext
                job.ensureActive()
                coordinator.commit(manifest, uploads, expectedHeadId = headId, previous = previous) { job.ensureActive() }
                p.setDataBytes(type, bytes)
                p.setDisplayBytes(type, manifest.chainBytes())
                task.updateInfo(type, OperationState.DONE, bytes = uploaded, content = "100%",
                    log = "Snapshot $id base=$isBase files=${plan.files.size} uploadedBytes=$uploaded moves=${plan.moves.size} deleted=${plan.tombstones.size} $stats")
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                task.updateInfo(type, OperationState.ERROR, log = "Snapshot backup: ${e.message ?: e.javaClass.simpleName}", content = "")
            } finally {
                if (staging.exists()) staging.deleteRecursively()
            }
        }
    }
}

internal fun Chain.SnapshotManifest.chainBytes() = base.totalSize + deltaSteps.sumOf { it.`object`?.totalSize ?: 0L }

internal fun toSnapshotEntries(entries: List<SnapshotEntryParcelable>): List<Chain.SnapshotEntry> {
    return entries.map {
        val kind = when (it.type) {
            SnapshotEntryParcelable.TYPE_FILE -> Chain.EntryType.FILE
            SnapshotEntryParcelable.TYPE_DIR -> Chain.EntryType.DIR
            SnapshotEntryParcelable.TYPE_SYMLINK -> Chain.EntryType.SYMLINK
            else -> error("Unknown file type: ${it.path}")
        }
        Chain.SnapshotEntry(it.path, kind, it.size, it.mtime, it.mode, it.uid, it.gid,
            it.symlinkTarget, it.contentSha256, it.dev, it.inode, it.mtimeNanos)
    }
}
