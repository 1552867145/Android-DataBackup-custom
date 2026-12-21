package com.xayah.core.service.util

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
    private data class PreflightKey(val packageName: String, val userId: Int, val type: DataType)
    private val preflight = mutableMapOf<PreflightKey, Prepared>()
    fun clearPreflight() {
        try { preflight.values.forEach { root.releaseSnapshotScan(it.entries) } }
        finally { preflight.clear() }
    }

    private fun summarizePaths(paths: Collection<String>, limit: Int = 50): String {
        if (paths.size <= limit) return paths.sorted().toString()
        val head = paths.asSequence().sorted().take(limit).toList()
        return "$head ... (+${paths.size - limit} more)"
    }

    private suspend fun scan(
        src: String, type: DataType, prior: List<Chain.SnapshotEntry>?, strict: Boolean, stats: Stats,
        forcedHashPaths: Set<String> = emptySet(),
    ): List<Chain.SnapshotEntry>? {
        val rules = PackagesSnapshotRules.forType(type)
        var attempt = 0
        while (true) {
            val scan = root.scanFileTreeStrictWithFilters(src, rules.roots, rules.patterns,
                if (strict) emptyList() else prior.orEmpty(), forceHashPaths = forcedHashPaths)
            stats.hashed += scan.hashedBytes
            stats.reused += scan.reusedFiles
            // Preflight and the verification scan inspect the same tree; do not count each skip twice.
            stats.skippedSpecial = maxOf(stats.skippedSpecial, scan.skippedSpecialFiles)
            for (example in scan.skippedSpecialExamples) if (stats.skippedExamples.size < 5) stats.skippedExamples.add(example)
            try { coroutineContext.ensureActive() } catch (failure: CancellationException) {
                root.releaseSnapshotScan(scan.snapshotEntries)
                throw failure
            }
            if (!scan.ok && scan.error == "SNAPSHOT_ROOT_MISSING" && type != DataType.PACKAGE_USER) return null
            if (!scan.ok && com.xayah.core.util.PackageBackupQuiescence.isRestartedError(scan.error) && attempt < MAX_QUIESCENCE_SCAN_RETRIES) {
                root.releaseSnapshotScan(scan.snapshotEntries)
                attempt++
                LogUtil.log { "PackagesSnapshotBackupUtil" to "Snapshot scan invalidated by target app restart; retrying ($attempt/$MAX_QUIESCENCE_SCAN_RETRIES) source=$src type=${type.type}" }
                continue
            }
            check(scan.ok) { "Snapshot scan failed source=$src type=${type.type} entries=${scan.entries.size} hashedBytes=${scan.hashedBytes} reusedFiles=${scan.reusedFiles} error=${scan.error}" }
            return scan.snapshotEntries ?: toSnapshotEntries(scan.entries)
        }
    }

    // Only used by the preserve guard. A failed scan must not rotate the last good version.
    suspend fun allUnchanged(store: SnapshotRemoteStore, remote: String, p: PackageEntity): Boolean = with(backup) {
        var stage = "preflight-read-head"
        var selectedType: DataType? = null
        var source = ""
        var stats = Stats()
        try {
            root.assertPackageQuiescence(p.packageName, p.userId)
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
                preflight[PreflightKey(p.packageName, p.userId, type)] = Prepared(previous, logical, entries, stats)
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
        } catch (e: Throwable) {
            LogUtil.log { "PackagesSnapshotBackupUtil" to snapshotBackupFailureLog(p.packageName, p.userId,
                selectedType?.type ?: "preflight", "preflight", stage, source, e) + "\n$stats" }
            throw e
        }
    }

    private data class Candidate(
        val v1: PackageSnapshotPlan.Plan?, val v2: PackageSnapshotPlan.LogicalPlan?,
        val upload: SnapshotCommitCoordinator.UploadObject?,
    ) {
        val unchanged get() = v1?.unchanged ?: requireNotNull(v2).unchanged
        val files get() = v1?.files ?: requireNotNull(v2).files
        val moves get() = v1?.moves ?: requireNotNull(v2).moves
        val tombstones get() = v1?.tombstones ?: requireNotNull(v2).tombstones
    }

    private suspend fun pack(
        dir: File, src: String, p: PackageEntity, type: DataType,
        files: List<Chain.SnapshotEntry>, objectId: String,
    ): PackageSnapshotPacking.Result {
        root.assertPackageQuiescence(p.packageName, p.userId)
        val ct = p.indexInfo.compressionType
        val level = backup.context.readCompressionLevel().first().coerceIn(1, 22)
        val threads = backup.context.readCompressionThreads().first().coerceIn(0, 16)
        return PackageSnapshotPacking.pack(root, dir, src, files, objectId, "${type.type}.${ct.suffix}", ct.name,
            ct.getCompressPara(level, threads),
            backup.context.readCloudSplitSize().first().bytes,
            "package=${p.packageName} user=${p.userId} type=${type.type}")
    }

    suspend fun backup(
        store: SnapshotRemoteStore, remote: String, p: PackageEntity, type: DataType, task: TaskDetailPackageEntity,
        deferHeadPublish: Boolean = false,
    ): com.xayah.core.util.PendingHeadUpdate? = withContext(Dispatchers.IO) {
        with(backup) {
            val id = UUID.randomUUID().toString()
            val staging = File(context.cacheDir, "snapshot_$id")
            var stage = "selection"
            var source = ""
            var stats = Stats()
            val ownedScans = mutableListOf<List<Chain.SnapshotEntry>>()
            try {
                if (!p.getDataSelected(type)) {
                    task.updateInfo(type, OperationState.SKIP)
                    return@withContext null
                }
                task.updateInfo(type, OperationState.PROCESSING, content = "SHA-256")
                val rootDir = Chain.packagesRoot(remote, p.packageName, p.userId)
                val coordinator = SnapshotCommitCoordinator(store, rootDir)
                val logicalStore = PackageLogicalSnapshotStore(store, rootDir)
                val cached = preflight.remove(PreflightKey(p.packageName, p.userId, type))
                cached?.entries?.let { ownedScans.add(it) }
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
                entries?.let { ownedScans.add(it) }
                if (entries == null) {
                    logical?.let { logicalStore.verifyBackupMetadata(it) }
                    previous?.let {
                        PackageSnapshotPlan.validate(it, type, p.packageName)
                        coordinator.verifyBackupMetadata(it)
                    }
                    task.updateInfo(type, OperationState.SKIP, log = "Source missing. Previous snapshot retained. $stats", content = "")
                    return@withContext null
                }
                val compression = p.indexInfo.compressionType.name
                val useLogical = logical != null && logical.compressionType == compression
                val stable = PackageSnapshotStableRetry.prepare(
                    initial = entries,
                    attempt = { current, round ->
                        root.assertPackageQuiescence(p.packageName, p.userId)
                        stage = "plan-${if (useLogical) "v2" else "v1"}-tree-attempt-$round"
                        val v1 = if (useLogical) null else PackageSnapshotPlan.create(previous, current, type, p.packageName, compression)
                        val v2 = if (useLogical) PackageSnapshotPlan.createLogical(requireNotNull(logical), current, type, p.packageName) else null
                        val files = v1?.files ?: requireNotNull(v2).files
                        val unchanged = v1?.unchanged ?: requireNotNull(v2).unchanged
                        val needsArchive = !unchanged && (v1?.parent == null && !useLogical || files.isNotEmpty())
                        if (!needsArchive) PackageSnapshotStableRetry.Attempt(Candidate(v1, v2, null))
                        else {
                            if (!staging.exists()) check(staging.mkdir()) {
                                "Cannot create snapshot staging directory path=${staging.path}"
                            }
                            // Keep only one archive attempt. Repacking a 60 GB base must not multiply local storage.
                            val local = File(staging, "attempt")
                            if (local.exists()) check(local.deleteRecursively() || root.deletePathStrict(local.path)) {
                                "Cannot remove prior local attempt: path=${local.path}"
                            }
                            check(local.mkdir()) { "Cannot create local snapshot attempt: path=${local.path} round=$round" }
                            stage = "pack-${if (useLogical) "v2" else "v1"}-payload-attempt-$round"
                            task.updateInfo(type, OperationState.PROCESSING, bytes = files.sumOf { it.size }, content = "tar attempt ${round + 1}")
                            val packed = pack(local, src, p, type, files,
                                Chain.objectIdForSnapshot(id, if (!useLogical && v1?.parent == null) "base" else "delta"))
                            PackageSnapshotStableRetry.Attempt(
                                if (packed.upload == null) null else Candidate(v1, v2, packed.upload),
                                packed.changedPaths, packed.packingFailure)
                        }
                    },
                    rescan = { current, forced ->
                        root.assertPackageQuiescence(p.packageName, p.userId)
                        stage = "rescan-source-forced-${forced.size}"
                        // This index was computed during this operation. Reuse its other hashes even
                        // when the initial strict scan option was enabled; archive verification remains strict.
                        val next = requireNotNull(scan(src, type, current, false, stats, forced)) {
                            "Snapshot source disappeared during retry: source=$src type=${type.type} forcedPaths=$forced"
                        }
                        // H12: release superseded scan indices immediately while keeping `current` alive
                        // so PackageSnapshotStableRetry.changedPaths(entries, refreshed) can diff them.
                        ownedScans.removeAll { old ->
                            if (old !== current && old !== next) {
                                root.releaseSnapshotScan(old)
                                true
                            } else {
                                false
                            }
                        }
                        if (ownedScans.none { it === next }) ownedScans.add(next)
                        PackageSnapshotPlan.validateTree(next, PackagesSnapshotRules.forType(type))
                        next
                    },
                    onRetry = { event ->
                        val text = "Snapshot retry package=${p.packageName} user=${p.userId} type=${type.type} snapshot=$id " +
                            "retry=${event.retry}/${event.limit} attempt=${event.attempt} exhausted=${event.exhausted} reason=${event.reason} changedEntries=${event.changedPaths.size} " +
                            "changedFiles=${event.changedFilePaths.size} " +
                            "paths=${summarizePaths(event.changedPaths)} forcedHashCount=${event.forcedHashPaths.size} forcedHashPaths=${summarizePaths(event.forcedHashPaths)}"
                        LogUtil.log { "PackagesSnapshotBackupUtil" to text }
                        task.updateInfo(type, OperationState.PROCESSING, log = text, content = "retry ${event.retry}/${event.limit}")
                    },
                )
                val finalEntries = stable.entries
                val finalPlan = stable.value
                val bytes = finalEntries.sumOf { if (it.type == Chain.EntryType.FILE) it.size else 0L }
                root.assertPackageQuiescence(p.packageName, p.userId)
                if (finalPlan.unchanged) {
                    if (useLogical) logicalStore.verifyBackupMetadata(requireNotNull(logical))
                    else coordinator.verifyBackupMetadata(requireNotNull(previous))
                    p.setDataBytes(type, bytes)
                    p.setDisplayBytes(type, if (useLogical) requireNotNull(logical).objects.sumOf { it.totalSize } else requireNotNull(previous).chainBytes())
                    task.updateInfo(type, OperationState.SKIP, bytes = 0, content = "",
                        log = "Verified unchanged snapshot ${if (useLogical) logical?.snapshotId else previous?.snapshotId} retries=${stable.retries} objectGetBytes=0 $stats")
                    return@withContext null
                }
                val upload = finalPlan.upload
                val uploadedBytes = upload?.`object`?.totalSize ?: 0L
                val uploads = if (upload == null) emptyMap() else mapOf(upload.`object`.objectId to upload)
                if (useLogical) {
                    val catalog = upload?.let { uploaded ->
                        val lazyMembers = object : AbstractList<SnapshotTar.Member>() {
                            override val size: Int get() = finalPlan.files.size
                            override fun get(index: Int): SnapshotTar.Member = finalPlan.files[index].let {
                                SnapshotTar.Member(it.path, it.size, requireNotNull(it.contentSha256) {
                                    "Logical payload SHA256 missing path=${it.path} type=${it.type} size=${it.size} source=$src"
                                }, null)
                            }
                        }
                        Logical.MemberCatalog(objectId = uploaded.`object`.objectId, members = lazyMembers)
                    }
                    stage = "build-v2-manifest"
                    val build = Logical.advance(requireNotNull(logical), finalEntries, id, UUID.randomUUID().toString(),
                        System.currentTimeMillis(), upload?.`object`, catalog)
                    task.updateInfo(type, OperationState.UPLOADING, bytes = uploadedBytes, content = "WebDAV")
                    val job = coroutineContext
                    job.ensureActive()
                    stage = "commit-v2-head"
                    root.assertPackageQuiescence(p.packageName, p.userId)
                    LogUtil.log { "PackagesSnapshotBackupUtil" to "Snapshot commit starting package=${p.packageName} user=${p.userId} type=${type.type} snapshot=$id mode=v2 representation=${build.manifest.representationId} files=${finalPlan.files.size} uploadBytes=$uploadedBytes" }
                    logicalStore.commitAdvance(build, uploads, requireNotNull(head) {
                        "Logical commit missing head package=${p.packageName} user=${p.userId} type=${type.type}"
                    }, logical, publishHead = !deferHeadPublish) { progress ->
                        LogUtil.log { "PackagesSnapshotBackupUtil" to "Snapshot commit progress package=${p.packageName} user=${p.userId} type=${type.type} snapshot=$id: $progress" }
                        job.ensureActive()
                    }
                    p.setDataBytes(type, bytes)
                    p.setDisplayBytes(type, build.manifest.objects.sumOf { it.totalSize })
                    task.updateInfo(type, OperationState.DONE, bytes = uploadedBytes, content = "100%",
                        log = "Snapshot $id representation=${build.manifest.representationId} files=${finalPlan.files.size} uploadedBytes=$uploadedBytes " +
                            "historicalObjectGetBytes=0 moves=${finalPlan.moves.size} deleted=${finalPlan.tombstones.size} retries=${stable.retries} $stats")
                    if (deferHeadPublish) com.xayah.core.util.PendingHeadUpdate(type.type, id, build.manifest.representationId) else null
                } else {
                    val plan = requireNotNull(finalPlan.v1)
                    stage = "build-v1-manifest"
                    val manifest = plan.manifest(id, type, p.packageName, compression, finalEntries, upload?.`object`)
                    task.updateInfo(type, OperationState.UPLOADING, bytes = uploadedBytes, content = "WebDAV")
                    val job = coroutineContext
                    job.ensureActive()
                    stage = "commit-v1-head"
                    root.assertPackageQuiescence(p.packageName, p.userId)
                    LogUtil.log { "PackagesSnapshotBackupUtil" to "Snapshot commit starting package=${p.packageName} user=${p.userId} type=${type.type} snapshot=$id mode=v1 base=${plan.parent == null} entries=${finalEntries.size} files=${plan.files.size} uploadBytes=$uploadedBytes" }
                    coordinator.commit(manifest, uploads, expectedHeadId = headId, previous = previous, publishHead = !deferHeadPublish) { progress ->
                        LogUtil.log { "PackagesSnapshotBackupUtil" to "Snapshot commit progress package=${p.packageName} user=${p.userId} type=${type.type} snapshot=$id: $progress" }
                        job.ensureActive()
                    }
                    p.setDataBytes(type, bytes)
                    p.setDisplayBytes(type, manifest.chainBytes())
                    task.updateInfo(type, OperationState.DONE, bytes = uploadedBytes, content = "100%",
                        log = "Snapshot $id base=${plan.parent == null} files=${plan.files.size} uploadedBytes=$uploadedBytes " +
                            "moves=${plan.moves.size} deleted=${plan.tombstones.size} retries=${stable.retries} $stats")
                    if (deferHeadPublish) com.xayah.core.util.PendingHeadUpdate(type.type, id, null) else null
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Throwable) {
                val failure = snapshotBackupFailureLog(p.packageName, p.userId, type.type, id, stage, source, e) + "\n$stats"
                LogUtil.log { "PackagesSnapshotBackupUtil" to failure }
                task.updateInfo(type, OperationState.ERROR, log = failure, content = "")
                null
            } finally {
                try {
                    if (staging.exists() && !staging.deleteRecursively()) {
                        runCatching {
                            withContext(kotlinx.coroutines.NonCancellable) {
                                root.deletePathStrict(staging.path)
                            }
                        }
                    }
                } finally {
                    ownedScans.forEach { root.releaseSnapshotScan(it) }
                }
            }
        }
    }

    companion object {
        private const val MAX_QUIESCENCE_SCAN_RETRIES = 3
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
