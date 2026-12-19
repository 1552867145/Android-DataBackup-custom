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
import com.xayah.core.util.LogUtil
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
        var skippedSpecial = 0
        val skippedExamples = linkedSetOf<String>()
        override fun toString() = "scanHashBytes=$hashed reusedFiles=$reused skippedSpecialFiles=$skippedSpecial skippedSpecialExamples=$skippedExamples"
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
        // Preflight and the verification scan inspect the same tree; do not count each skip twice.
        stats.skippedSpecial = maxOf(stats.skippedSpecial, scan.skippedSpecialFiles)
        for (example in scan.skippedSpecialExamples) if (stats.skippedExamples.size < 5) stats.skippedExamples.add(example)
        coroutineContext.ensureActive()
        if (!scan.ok && scan.error == "SNAPSHOT_ROOT_MISSING" && type != DataType.PACKAGE_USER) return null
        check(scan.ok) { "Snapshot scan failed source=$src type=${type.type} entries=${scan.entries.size} hashedBytes=${scan.hashedBytes} reusedFiles=${scan.reusedFiles} error=${scan.error}" }
        return toSnapshotEntries(scan.entries)
    }

    // Only used by the preserve guard. A failed scan must not rotate the last good version.
    suspend fun allUnchanged(store: SnapshotRemoteStore, remote: String, p: PackageEntity): Boolean = with(backup) {
        var stage = "preflight-read-head"
        var selectedType: DataType? = null
        var source = ""
        var stats = Stats()
        try {
            val rootDir = Chain.packagesRoot(remote, p.packageName, p.userId)
            val coordinator = SnapshotCommitCoordinator(store, rootDir)
            val logicalStore = PackageLogicalSnapshotStore(store, rootDir)
            val head = coordinator.readHead()
            val strict = context.readSnapshotStrict().first()
            for (type in listOf(DataType.PACKAGE_USER, DataType.PACKAGE_USER_DE, DataType.PACKAGE_DATA,
                DataType.PACKAGE_OBB, DataType.PACKAGE_MEDIA)) {
                if (!p.getDataSelected(type)) continue
                selectedType = type
                stats = Stats()
                source = "${type.srcDir(p.userId)}/${p.packageName}"
                stage = "preflight-validate-prior"
                val id = head?.snapshots?.get(type.type)
                val logical = head?.representations?.get(type.type)?.let {
                    requireNotNull(logicalStore.readRepresentation(it)) { "Missing representation: $it" }.also { manifest ->
                        require(manifest.snapshotId == id) { "Representation snapshot mismatch package=${p.packageName} user=${p.userId} type=${type.type} representation=${manifest.representationId} actualSnapshot=${manifest.snapshotId} headSnapshot=$id" }
                        PackageSnapshotPlan.validate(manifest, type, p.packageName)
                    }
                }
                val previous = if (logical == null) id?.let { coordinator.readManifest(it) ?: error("Missing snapshot: $it") } else null
                if (previous != null) PackageSnapshotPlan.validate(previous, type, p.packageName)
                if (previous == null && logical == null && type == DataType.PACKAGE_USER) return false
                stage = "preflight-scan-source"
                val entries = scan(source, type, logical?.entries ?: previous?.entries, strict, stats)
                preflight[type] = Prepared(previous, logical, entries, stats)
                if (entries == null) continue
                stage = "preflight-plan-tree"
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
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            LogUtil.log { "PackagesSnapshotBackupUtil" to snapshotBackupFailureLog(p.packageName, p.userId,
                selectedType?.type ?: "preflight", "preflight", stage, source, e) + "\n$stats" }
            throw e
        }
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
        check(result.isSuccess) { "Snapshot tar failed package=${p.packageName} user=${p.userId} type=${type.type} object=$objectId source=$src archive=${archive.path} exit=${result.code} output=${result.outString.take(2000)}" }
        // Validate the exact member list and payload hashes. A transient source change can escape
        // even the two tree scans if an app changes a file and then changes it back during tar.
        SnapshotTar.writePlan(list.outputStream(), files.map {
            SnapshotTar.Member(it.path, it.size, requireNotNull(it.contentSha256) {
                "Snapshot payload SHA256 missing path=${it.path} type=${it.type} size=${it.size} object=$objectId source=$src"
            }, null)
        })
        ParcelFileDescriptor.open(archive, ParcelFileDescriptor.MODE_READ_ONLY).use { input ->
            ParcelFileDescriptor.open(list, ParcelFileDescriptor.MODE_READ_ONLY).use { expected ->
                check(root.extractSnapshotStream(input, expected, "", ct.name)) { "Snapshot archive verification failed package=${p.packageName} user=${p.userId} type=${type.type} object=$objectId archive=${archive.path} expectedMembers=${files.size} compression=${ct.name}" }
            }
        }
        val threshold = context.readCloudSplitSize().first().bytes
        val paths = if (SplitUtil.shouldSplit(archive.length(), threshold)) {
            val split = SplitUtil.split(archive.path, threshold)
            check(split.isSuccess) { "Snapshot split failed object=$objectId archive=${archive.path} actualSize=${archive.length()} threshold=$threshold output=${split.outString.take(2000)}" }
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
            var stage = "selection"
            var source = ""
            var stats = Stats()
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
                stage = "read-head"
                val head = coordinator.readHead()
                val headId = head?.snapshots?.get(type.type)
                val representationId = head?.representations?.get(type.type)
                stage = "validate-prior-v2"
                val logical = representationId?.let {
                    cached?.logical?.takeIf { manifest -> manifest.representationId == it && manifest.snapshotId == headId }
                        ?: requireNotNull(logicalStore.readRepresentation(it)) { "Missing representation: $it" }
                }
                if (logical != null) {
                    require(logical.snapshotId == headId) { "Representation snapshot mismatch package=${p.packageName} user=${p.userId} type=${type.type} representation=${logical.representationId} actualSnapshot=${logical.snapshotId} headSnapshot=$headId" }
                    PackageSnapshotPlan.validate(logical, type, p.packageName)
                }
                stage = "validate-prior-v1"
                val previous = if (logical == null) headId?.let { headId ->
                    cached?.previous?.takeIf { it.snapshotId == headId }
                        ?: coordinator.readManifest(headId) ?: error("Missing snapshot: $headId")
                } else null
                if (cached != null) check(cached.previous === previous && cached.logical === logical) { "Snapshot changed after preflight package=${p.packageName} user=${p.userId} type=${type.type} cachedSnapshot=${cached.previous?.snapshotId} currentSnapshot=${previous?.snapshotId} cachedRepresentation=${cached.logical?.representationId} currentRepresentation=${logical?.representationId}" }
                if (previous != null) PackageSnapshotPlan.validate(previous, type, p.packageName)
                val strict = context.readSnapshotStrict().first()
                stats = cached?.stats ?: stats
                val src = "${type.srcDir(p.userId)}/${p.packageName}"
                source = src
                stage = "scan-source"
                val entries = scan(src, type, cached?.entries ?: logical?.entries ?: previous?.entries, strict, stats)
                if (entries == null) {
                    logical?.let { logicalStore.verifyBackupMetadata(it) }
                    previous?.let {
                        PackageSnapshotPlan.validate(it, type, p.packageName)
                        coordinator.verifyBackupMetadata(it)
                    }
                    task.updateInfo(type, OperationState.SKIP, log = "Source missing. Previous snapshot retained. $stats", content = "")
                    return@withContext
                }
                val compression = p.indexInfo.compressionType.name
                val bytes = entries.sumOf { if (it.type == Chain.EntryType.FILE) it.size else 0L }
                if (logical != null && logical.compressionType == compression) {
                    stage = "plan-v2-tree"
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
                        stage = "pack-v2-payload"
                        check(staging.mkdir()) { "Cannot create snapshot staging directory path=${staging.path} exists=${staging.exists()} isDirectory=${staging.isDirectory}" }
                        task.updateInfo(type, OperationState.PROCESSING, bytes = plan.files.sumOf { it.size }, content = "tar")
                        pack(staging, src, p, type, plan.files, Chain.objectIdForSnapshot(id, "delta"))
                    } else null
                    stage = "rescan-v2-source"
                    check(scan(src, type, entries, strict, stats) == entries) { "Source changed during backup source=$src type=${type.type} expectedEntries=${entries.size}; head unchanged" }
                    val catalog = upload?.let { uploaded -> Logical.MemberCatalog(objectId = uploaded.`object`.objectId, members = plan.files.map {
                        SnapshotTar.Member(it.path, it.size, requireNotNull(it.contentSha256) {
                            "Logical payload SHA256 missing path=${it.path} type=${it.type} size=${it.size} source=$src"
                        }, null)
                    }) }
                    stage = "build-v2-manifest"
                    val build = Logical.advance(logical, entries, id, UUID.randomUUID().toString(), System.currentTimeMillis(), upload?.`object`, catalog)
                    val uploads = if (upload == null) emptyMap() else mapOf(upload.`object`.objectId to upload)
                    val uploaded = upload?.`object`?.totalSize ?: 0L
                    task.updateInfo(type, OperationState.UPLOADING, bytes = uploaded, content = "WebDAV")
                    val job = coroutineContext
                    job.ensureActive()
                    stage = "commit-v2-head"
                    logicalStore.commitAdvance(build, uploads, requireNotNull(head) {
                        "Logical commit missing head package=${p.packageName} user=${p.userId} type=${type.type} priorRepresentation=${logical.representationId}"
                    }, logical) { job.ensureActive() }
                    p.setDataBytes(type, bytes)
                    p.setDisplayBytes(type, build.manifest.objects.sumOf { it.totalSize })
                    task.updateInfo(type, OperationState.DONE, bytes = uploaded, content = "100%",
                        log = "Snapshot $id representation=${build.manifest.representationId} files=${plan.files.size} uploadedBytes=$uploaded historicalObjectGetBytes=0 moves=${plan.moves.size} deleted=${plan.tombstones.size} $stats")
                    return@withContext
                }
                // A user-selected compression change starts an ordinary full v1 backup. The
                // coordinator preserves every other data type's active representation.
                stage = "plan-v1-tree"
                val plan = PackageSnapshotPlan.create(previous, entries, type, p.packageName, compression)
                if (plan.unchanged) {
                    val current = requireNotNull(previous) {
                        "Unchanged v1 plan missing parent package=${p.packageName} user=${p.userId} type=${type.type} headSnapshot=$headId"
                    }
                    coordinator.verifyBackupMetadata(current)
                    p.setDataBytes(type, bytes)
                    p.setDisplayBytes(type, current.chainBytes())
                    task.updateInfo(type, OperationState.SKIP, bytes = 0, log = "Verified unchanged snapshot ${current.snapshotId} $stats", content = "")
                    return@withContext
                }
                val isBase = plan.parent == null
                val upload = if (isBase || plan.files.isNotEmpty()) {
                    stage = "pack-v1-payload"
                    check(staging.mkdir()) { "Cannot create snapshot staging directory path=${staging.path} exists=${staging.exists()} isDirectory=${staging.isDirectory}" }
                    task.updateInfo(type, OperationState.PROCESSING, bytes = plan.files.sumOf { it.size }, content = "tar")
                    pack(staging, src, p, type, plan.files, Chain.objectIdForSnapshot(id, if (isBase) "base" else "delta"))
                } else null
                stage = "rescan-v1-source"
                check(scan(src, type, entries, strict, stats) == entries) { "Source changed during backup source=$src type=${type.type} expectedEntries=${entries.size}; head unchanged" }
                stage = "build-v1-manifest"
                val manifest = plan.manifest(id, type, p.packageName, compression, entries, upload?.`object`)
                val uploads = if (upload == null) emptyMap() else mapOf(upload.`object`.objectId to upload)
                val uploaded = upload?.`object`?.totalSize ?: 0L
                task.updateInfo(type, OperationState.UPLOADING, bytes = uploaded, content = "WebDAV")
                val job = coroutineContext
                job.ensureActive()
                stage = "commit-v1-head"
                coordinator.commit(manifest, uploads, expectedHeadId = headId, previous = previous) { job.ensureActive() }
                p.setDataBytes(type, bytes)
                p.setDisplayBytes(type, manifest.chainBytes())
                task.updateInfo(type, OperationState.DONE, bytes = uploaded, content = "100%",
                    log = "Snapshot $id base=$isBase files=${plan.files.size} uploadedBytes=$uploaded moves=${plan.moves.size} deleted=${plan.tombstones.size} $stats")
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                val failure = snapshotBackupFailureLog(p.packageName, p.userId, type.type, id, stage, source, e) + "\n$stats"
                LogUtil.log { "PackagesSnapshotBackupUtil" to failure }
                task.updateInfo(type, OperationState.ERROR, log = failure, content = "")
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
            else -> error("Unknown snapshot file type path=${it.path} actualType=${it.type} size=${it.size} mtime=${it.mtime} mode=${it.mode} target=${it.symlinkTarget}")
        }
        Chain.SnapshotEntry(it.path, kind, it.size, it.mtime, it.mode, it.uid, it.gid,
            it.symlinkTarget, it.contentSha256, it.dev, it.inode, it.mtimeNanos)
    }
}

internal fun snapshotBackupFailureLog(
    packageName: String, userId: Int, dataType: String, snapshotId: String, stage: String, source: String,
    error: Throwable,
): String = "Snapshot backup failed package=$packageName user=$userId type=$dataType snapshot=$snapshotId stage=$stage source=$source\n${error.stackTraceToString()}"
