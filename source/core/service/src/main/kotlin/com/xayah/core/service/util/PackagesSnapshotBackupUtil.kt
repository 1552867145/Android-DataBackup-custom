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
import com.xayah.core.util.CheckpointHeadMismatchException
import com.xayah.core.util.CheckpointLocalCorruptionException
import com.xayah.core.util.FileSnapshotChainUtil as Chain
import com.xayah.core.util.ManifestCompression
import com.xayah.core.util.PackageLogicalSnapshot as Logical
import com.xayah.core.util.PackageLogicalSnapshotStore
import com.xayah.core.util.LogUtil
import com.xayah.core.util.PendingHeadUpdate
import com.xayah.core.util.SnapshotCheckpointStore
import com.xayah.core.util.SnapshotCommitCoordinator
import com.xayah.core.util.SnapshotRemoteStore
import com.xayah.core.util.SnapshotTar
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import java.io.File
import java.io.IOException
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

    private fun checkpointStore(): SnapshotCheckpointStore =
        SnapshotCheckpointStore(SnapshotCheckpointStore.defaultRootDir(backup.context.filesDir))

    private suspend fun deleteSlotStrict(store: SnapshotCheckpointStore, slotKey: String) {
        if (!store.deleteSlot(slotKey)) {
            val dir = store.slotDir(slotKey)
            if (dir.exists()) {
                runCatching {
                    withContext(NonCancellable) {
                        root.deletePathStrict(dir.path)
                    }
                }
            }
        }
    }

    /** 在批次 head 原子发布成功后清理本次暂留的本地断点与分卷目录。 */
    suspend fun cleanCheckpoints(slotKeys: Collection<String>) {
        if (slotKeys.isEmpty()) return
        val store = checkpointStore()
        slotKeys.forEach { key ->
            deleteSlotStrict(store, key)
        }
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

    private fun isCheckpointHeadCompatible(
        record: SnapshotCheckpointStore.Record,
        head: Chain.SnapshotHead?,
    ): Boolean {
        val actualHeadId = head?.snapshots?.get(record.dataType)
        val actualRepId = head?.representations?.get(record.dataType)
        return actualHeadId == record.expectedHeadId && actualRepId == record.expectedRepresentationId
    }

    // Only used by the preserve guard. A failed scan must not rotate the last good version.
    suspend fun allUnchanged(
        store: SnapshotRemoteStore,
        remote: String,
        p: PackageEntity,
        cloudName: String = "",
    ): Boolean = with(backup) {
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
            val cpStore = checkpointStore()
            // R2 优先：若任一选中数据类型存在有效且与当前远端 head 一致的断点，直接跳过耗时预扫描进入续传
            for (type in listOf(DataType.PACKAGE_USER, DataType.PACKAGE_USER_DE, DataType.PACKAGE_DATA,
                DataType.PACKAGE_OBB, DataType.PACKAGE_MEDIA)) {
                if (!p.getDataSelected(type)) continue
                val loaded = cpStore.load(cloudName, remote, p.packageName, p.userId, type.type)
                if (loaded != null &&
                    loaded.record.compressionType == p.indexInfo.compressionType.name &&
                    isCheckpointHeadCompatible(loaded.record, head) &&
                    cpStore.validateLocalArtifacts(loaded, verifyPartMd5 = false).valid
                ) {
                    LogUtil.log {
                        "PackagesSnapshotBackupUtil" to "Preflight detected resumable checkpoint for " +
                            "package=${p.packageName} user=${p.userId} type=${type.type} " +
                            "uploaded=${loaded.record.uploadedParts.size}/${loaded.record.`object`.parts.size}; bypassing unchanged scan"
                    }
                    return false
                }
            }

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

    /** 将 attempt 子目录里校验通过的分卷零拷贝移到 checkpoint staging 根目录，并清理空 attempt 目录。 */
    private fun promoteAttemptPartsToStaging(
        attemptDir: File,
        stagingDir: File,
        upload: SnapshotCommitCoordinator.UploadObject,
    ): SnapshotCommitCoordinator.UploadObject {
        val promoted = LinkedHashMap<String, File>(upload.partFiles.size)
        upload.partFiles.forEach { (name, srcFile) ->
            val dstFile = File(stagingDir, name)
            if (srcFile.canonicalPath != dstFile.canonicalPath) {
                if (dstFile.exists()) dstFile.delete()
                if (!srcFile.renameTo(dstFile)) {
                    throw IOException("Failed to promote packed part ${srcFile.path} -> ${dstFile.path}")
                }
            }
            promoted[name] = dstFile
        }
        attemptDir.deleteRecursively()
        return upload.copy(partFiles = promoted)
    }

    suspend fun backup(
        store: SnapshotRemoteStore,
        remote: String,
        p: PackageEntity,
        type: DataType,
        task: TaskDetailPackageEntity,
        deferHeadPublish: Boolean = false,
        cloudName: String = "",
        onCheckpointStaged: (slotKey: String) -> Unit = {},
        protectedSlotKeys: Set<String> = emptySet(),
    ): PendingHeadUpdate? = withContext(Dispatchers.IO) {
        with(backup) {
            val cpStore = checkpointStore()
            runCatching {
                cpStore.findExpiredSlotKeys().forEach { expiredSlotKey ->
                    if (expiredSlotKey !in protectedSlotKeys) {
                        deleteSlotStrict(cpStore, expiredSlotKey)
                    }
                }
            }
            val slotKey = cpStore.slotKey(cloudName, remote, p.packageName, p.userId, type.type)
            var id = UUID.randomUUID().toString()
            var stagingCreatedForFreshRun = false
            var checkpointPersisted = false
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
                var cached = preflight.remove(PreflightKey(p.packageName, p.userId, type))
                cached?.entries?.let { ownedScans.add(it) }
                stage = "read-head"
                var head = coordinator.readHead()
                var headId = head?.snapshots?.get(type.type)
                var representationId = head?.representations?.get(type.type)
                val compression = p.indexInfo.compressionType.name

                // -----------------------------------------------------------------
                // R2 跨次断点续传快路径：仅当远端 head 未变、压缩方式一致且本地分卷/manifest 校验完好时启用
                // -----------------------------------------------------------------
                val existingCheckpoint = cpStore.loadBySlotKey(slotKey)
                if (existingCheckpoint != null) {
                    val rec = existingCheckpoint.record
                    val headOk = isCheckpointHeadCompatible(rec, head)
                    val compOk = rec.compressionType == compression
                    val localCheck = if (headOk && compOk) {
                        // 先做快速结构/大小/manifest SHA-256 预检；紧随其后的 commitFromCheckpoint /
                        // commitAdvanceFromCheckpoint 会执行唯一一次权威全量分卷 MD5 校验，避免 50+ GiB 重复算两遍
                        cpStore.validateLocalArtifacts(existingCheckpoint, verifyPartMd5 = false)
                    } else {
                        SnapshotCheckpointStore.ValidationResult(false, "skipped (headOk=$headOk compOk=$compOk)")
                    }
                    if (headOk && compOk && localCheck.valid) {
                        id = rec.snapshotId
                        checkpointPersisted = true
                        val partFiles = cpStore.partFilesMap(existingCheckpoint)
                        val resumeUpload = SnapshotCommitCoordinator.UploadObject(
                            `object` = rec.`object`,
                            partFiles = partFiles,
                            md5Text = rec.md5Text,
                            preverifiedMd5 = false,
                        )
                        val uploadedBefore = rec.uploadedParts.size
                        val totalParts = rec.`object`.parts.size
                        val resumeProgressTracker = SnapshotUploadProgressTracker(
                            prefix = "Resume",
                            initialUploadedParts = rec.uploadedParts,
                            initialTotalParts = totalParts,
                            onContentChanged = { content ->
                                runCatching {
                                    runBlocking {
                                        task.updateInfo(
                                            type,
                                            OperationState.UPLOADING,
                                            bytes = rec.`object`.totalSize,
                                            content = content,
                                        )
                                    }
                                }
                            },
                        )
                        val grant = SnapshotCommitCoordinator.ResumeGrant(
                            objectId = rec.`object`.objectId,
                            uploadedParts = rec.uploadedParts,
                            md5Uploaded = rec.md5Uploaded,
                            onPartUploaded = { partName ->
                                cpStore.markPartUploaded(slotKey, partName)
                                resumeProgressTracker.onPartUploaded(partName)
                            },
                            onPartUnconfirmed = { partName ->
                                cpStore.markPartUnconfirmed(slotKey, partName)
                                resumeProgressTracker.onPartUnconfirmed(partName)
                            },
                            onMd5Uploaded = {
                                cpStore.markMd5Uploaded(slotKey)
                                resumeProgressTracker.onMd5Uploaded()
                            },
                            adaptiveResplit = SnapshotCommitCoordinator.AdaptiveResplitConfig(),
                            onAdaptiveResplit = { oldPartName, targetSubPartBytes ->
                                val res = cpStore.replacePartWithSubParts(slotKey, oldPartName, targetSubPartBytes)
                                resumeProgressTracker.onAdaptiveResplit(oldPartName, res.updatedObject.parts.size)
                                SnapshotCommitCoordinator.AdaptiveResplitOutcome(
                                    updatedObject = res.updatedObject,
                                    updatedPartFiles = res.allPartFiles,
                                    subParts = res.subParts,
                                    updatedManifestFile = res.manifestFile,
                                )
                            },
                            initialOriginStallAbsOffsets = rec.originStallAbsOffsets.orEmpty(),
                            onOriginStallRecorded = { originName, absOffset ->
                                cpStore.recordOriginStallOffset(slotKey, originName, absOffset)
                            },
                            initialProactivelyResplitOrigins = rec.proactivelyResplitOrigins.orEmpty(),
                            onProactivelyResplitOriginRecorded = { originName ->
                                cpStore.recordProactivelyResplitOrigin(slotKey, originName)
                            },
                        )
                        resumeProgressTracker.emitInitial()
                        val job = coroutineContext
                        job.ensureActive()
                        LogUtil.log {
                            "PackagesSnapshotBackupUtil" to "R2 resuming checkpoint package=${p.packageName} user=${p.userId} " +
                                "type=${type.type} mode=${rec.mode} snapshot=${rec.snapshotId} object=${rec.`object`.objectId} " +
                                "uploaded=$uploadedBefore/$totalParts createdAt=${rec.createdAt}"
                        }
                        try {
                            stage = "resume-${rec.mode}-commit"
                            if (rec.mode == SnapshotCheckpointStore.MODE_V2) {
                                logicalStore.commitAdvanceFromCheckpoint(
                                    record = rec,
                                    upload = resumeUpload,
                                    representationFile = existingCheckpoint.manifestFile,
                                    catalogFile = existingCheckpoint.catalogFile,
                                    resumeGrant = grant,
                                    publishHead = !deferHeadPublish,
                                ) { progress ->
                                    LogUtil.log { "PackagesSnapshotBackupUtil" to "Snapshot resume progress package=${p.packageName} user=${p.userId} type=${type.type} snapshot=${rec.snapshotId}: $progress" }
                                    job.ensureActive()
                                }
                            } else {
                                coordinator.commitFromCheckpoint(
                                    record = rec,
                                    upload = resumeUpload,
                                    compressedManifestFile = existingCheckpoint.manifestFile,
                                    resumeGrant = grant,
                                    publishHead = !deferHeadPublish,
                                ) { progress ->
                                    LogUtil.log { "PackagesSnapshotBackupUtil" to "Snapshot resume progress package=${p.packageName} user=${p.userId} type=${type.type} snapshot=${rec.snapshotId}: $progress" }
                                    job.ensureActive()
                                }
                            }
                            p.setDataBytes(type, rec.sourceDataBytes)
                            p.setDisplayBytes(type, rec.displayBytes)
                            if (deferHeadPublish) {
                                runCatching { cpStore.refreshExpiry(slotKey) }
                                onCheckpointStaged(slotKey)
                            } else {
                                deleteSlotStrict(cpStore, slotKey)
                            }
                            task.updateInfo(
                                type,
                                OperationState.DONE,
                                bytes = rec.`object`.totalSize,
                                content = "100%",
                                log = "Resumed snapshot ${rec.snapshotId} (mode=${rec.mode}, skipped $uploadedBefore/$totalParts uploaded parts, totalBytes=${rec.`object`.totalSize})",
                            )
                            return@withContext if (deferHeadPublish) {
                                PendingHeadUpdate(type.type, rec.snapshotId, rec.representationId)
                            } else {
                                null
                            }
                        } catch (headChanged: CheckpointHeadMismatchException) {
                            LogUtil.log {
                                "PackagesSnapshotBackupUtil" to "R2 invalidating stale checkpoint due to concurrent remote head change: " +
                                    "package=${p.packageName} user=${p.userId} type=${type.type}: ${headChanged.message}"
                            }
                            deleteSlotStrict(cpStore, slotKey)
                            checkpointPersisted = false
                            if (deferHeadPublish) {
                                throw headChanged
                            }
                            id = UUID.randomUUID().toString()
                            cached = null
                            stage = "read-head"
                            head = coordinator.readHead()
                            headId = head?.snapshots?.get(type.type)
                            representationId = head?.representations?.get(type.type)
                            // 远端 head 已变，作废断点并基于最新 head 回落到下面的全新扫描打包
                        } catch (corrupt: CheckpointLocalCorruptionException) {
                            LogUtil.log {
                                "PackagesSnapshotBackupUtil" to "R2 discarding corrupted local checkpoint after MD5/SHA-256 check: " +
                                    "package=${p.packageName} user=${p.userId} type=${type.type}: ${corrupt.message}"
                            }
                            deleteSlotStrict(cpStore, slotKey)
                            checkpointPersisted = false
                            id = UUID.randomUUID().toString()
                            // 本地断点分卷或 manifest 校验失败，作废断点并回落到全新扫描打包
                        }
                    } else {
                        LogUtil.log {
                            "PackagesSnapshotBackupUtil" to "R2 discarding invalid/stale checkpoint package=${p.packageName} " +
                                "user=${p.userId} type=${type.type} headOk=$headOk compOk=$compOk localValid=${localCheck.valid} reason=${localCheck.reason}"
                        }
                        deleteSlotStrict(cpStore, slotKey)
                    }
                }

                // -----------------------------------------------------------------
                // 正常全新扫描打包路径（打包完成并校验 MD5 后在 filesDir 持久化 R2 checkpoint）
                // -----------------------------------------------------------------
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
                val useLogical = logical != null && logical.compressionType == compression
                var stagingDir: File? = null
                var attemptDir: File? = null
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
                            if (stagingDir == null) {
                                val spaceStatus = cpStore.checkDiskSpace(files.sumOf { it.size })
                                if (spaceStatus.lowSpace) {
                                    LogUtil.log {
                                        "PackagesSnapshotBackupUtil" to "Low local storage warning before staging snapshot: " +
                                            "usable=${spaceStatus.usableBytes} needed~=${spaceStatus.neededBytes} dir=${cpStore.rootDir.path}"
                                    }
                                }
                                deleteSlotStrict(cpStore, slotKey)
                                stagingDir = cpStore.prepareFreshSlot(slotKey)
                                stagingCreatedForFreshRun = true
                            }
                            // Keep only one archive attempt. Repacking a 60 GB base must not multiply local storage.
                            val local = File(requireNotNull(stagingDir), "attempt")
                            attemptDir = local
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
                val rawUpload = finalPlan.upload
                val upload = if (rawUpload != null && stagingDir != null && attemptDir != null) {
                    promoteAttemptPartsToStaging(attemptDir!!, stagingDir!!, rawUpload)
                } else {
                    rawUpload
                }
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
                    val now = System.currentTimeMillis()
                    val build = Logical.advance(requireNotNull(logical), finalEntries, id, UUID.randomUUID().toString(),
                        now, upload?.`object`, catalog)
                    val displayBytes = build.manifest.objects.sumOf { it.totalSize }

                    // 持久化 R2 checkpoint（仅在存在待上传归档对象时）
                    var grant: SnapshotCommitCoordinator.ResumeGrant? = null
                    if (upload != null) {
                        stage = "persist-v2-checkpoint"
                        val slotDir = cpStore.slotDir(slotKey)
                        val manifestSpool = File(slotDir, SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
                        val (manifestSize, manifestSha256) = cpStore.writeSpoolAndHash(manifestSpool) { out ->
                            out.bufferedWriter(Charsets.UTF_8).use { writer ->
                                Logical.writeManifest(build.manifest, writer)
                            }
                        }
                        val checksumText = PackageLogicalSnapshotStore.checksumText(manifestSha256, build.manifest.representationId)
                        var catalogSpoolName: String? = null
                        val catalogRef = build.manifest.catalogs.firstOrNull { it.objectId == upload.`object`.objectId }
                        if (catalog != null && catalogRef != null) {
                            catalogSpoolName = SnapshotCheckpointStore.CATALOG_SPOOL_NAME
                            val catalogSpool = File(slotDir, catalogSpoolName)
                            cpStore.writeSpoolAndHash(catalogSpool) { out ->
                                out.write(Logical.serializeCatalog(catalog).toByteArray(Charsets.UTF_8))
                            }
                        }
                        val record = SnapshotCheckpointStore.Record(
                            cloudName = cloudName,
                            remotePath = remote,
                            packageName = p.packageName,
                            userId = p.userId,
                            dataType = type.type,
                            mode = SnapshotCheckpointStore.MODE_V2,
                            createdAt = now,
                            updatedAt = now,
                            expiresAt = cpStore.defaultExpiresAt(now),
                            snapshotId = id,
                            representationId = build.manifest.representationId,
                            expectedHeadId = headId,
                            expectedRepresentationId = representationId,
                            compressionType = compression,
                            sourceDataBytes = bytes,
                            displayBytes = displayBytes,
                            `object` = upload.`object`,
                            md5Text = upload.md5Text,
                            manifestSha256 = manifestSha256,
                            manifestSize = manifestSize,
                            manifestChecksumText = checksumText,
                            catalogSpoolName = catalogSpoolName,
                            catalogRef = catalogRef,
                        )
                        cpStore.save(slotKey, record)
                        checkpointPersisted = true
                        val uploadProgressTracker = SnapshotUploadProgressTracker(
                            prefix = "Upload",
                            initialUploadedParts = emptyList(),
                            initialTotalParts = upload.`object`.parts.size,
                            onContentChanged = { content ->
                                runCatching {
                                    runBlocking {
                                        task.updateInfo(
                                            type,
                                            OperationState.UPLOADING,
                                            bytes = uploadedBytes,
                                            content = content,
                                        )
                                    }
                                }
                            },
                        )
                        grant = SnapshotCommitCoordinator.ResumeGrant(
                            objectId = upload.`object`.objectId,
                            onPartUploaded = { partName ->
                                cpStore.markPartUploaded(slotKey, partName)
                                uploadProgressTracker.onPartUploaded(partName)
                            },
                            onPartUnconfirmed = { partName ->
                                cpStore.markPartUnconfirmed(slotKey, partName)
                                uploadProgressTracker.onPartUnconfirmed(partName)
                            },
                            onMd5Uploaded = {
                                cpStore.markMd5Uploaded(slotKey)
                                uploadProgressTracker.onMd5Uploaded()
                            },
                            adaptiveResplit = SnapshotCommitCoordinator.AdaptiveResplitConfig(),
                            onAdaptiveResplit = { oldPartName, targetSubPartBytes ->
                                val res = cpStore.replacePartWithSubParts(slotKey, oldPartName, targetSubPartBytes)
                                uploadProgressTracker.onAdaptiveResplit(oldPartName, res.updatedObject.parts.size)
                                SnapshotCommitCoordinator.AdaptiveResplitOutcome(
                                    updatedObject = res.updatedObject,
                                    updatedPartFiles = res.allPartFiles,
                                    subParts = res.subParts,
                                    updatedManifestFile = res.manifestFile,
                                )
                            },
                            onOriginStallRecorded = { originName, absOffset ->
                                cpStore.recordOriginStallOffset(slotKey, originName, absOffset)
                            },
                            onProactivelyResplitOriginRecorded = { originName ->
                                cpStore.recordProactivelyResplitOrigin(slotKey, originName)
                            },
                        )
                        uploadProgressTracker.emitInitial()
                    } else {
                        task.updateInfo(type, OperationState.UPLOADING, bytes = uploadedBytes, content = "Upload")
                    }
                    val job = coroutineContext
                    job.ensureActive()
                    stage = "commit-v2-head"
                    root.assertPackageQuiescence(p.packageName, p.userId)
                    LogUtil.log { "PackagesSnapshotBackupUtil" to "Snapshot commit starting package=${p.packageName} user=${p.userId} type=${type.type} snapshot=$id mode=v2 representation=${build.manifest.representationId} files=${finalPlan.files.size} uploadBytes=$uploadedBytes" }
                    logicalStore.commitAdvance(
                        build = build,
                        uploads = uploads,
                        expectedHead = requireNotNull(head) {
                            "Logical commit missing head package=${p.packageName} user=${p.userId} type=${type.type}"
                        },
                        previous = logical,
                        publishHead = !deferHeadPublish,
                        resumeGrant = grant,
                    ) { progress ->
                        LogUtil.log { "PackagesSnapshotBackupUtil" to "Snapshot commit progress package=${p.packageName} user=${p.userId} type=${type.type} snapshot=$id: $progress" }
                        job.ensureActive()
                    }
                    p.setDataBytes(type, bytes)
                    p.setDisplayBytes(type, displayBytes)
                    if (checkpointPersisted) {
                        if (deferHeadPublish) {
                            // 保持 checkpointPersisted=true，避免 finally 在批次 head 发布前误删断点；
                            // 由 BackupServiceCloudImpl.onPackageBackupCommit 发布成功后统一清理。
                            onCheckpointStaged(slotKey)
                        } else {
                            deleteSlotStrict(cpStore, slotKey)
                            checkpointPersisted = false
                        }
                    }
                    task.updateInfo(type, OperationState.DONE, bytes = uploadedBytes, content = "100%",
                        log = "Snapshot $id representation=${build.manifest.representationId} files=${finalPlan.files.size} uploadedBytes=$uploadedBytes " +
                            "historicalObjectGetBytes=0 moves=${finalPlan.moves.size} deleted=${finalPlan.tombstones.size} retries=${stable.retries} $stats")
                    if (deferHeadPublish) PendingHeadUpdate(type.type, id, build.manifest.representationId) else null
                } else {
                    val plan = requireNotNull(finalPlan.v1)
                    stage = "build-v1-manifest"
                    val manifest = plan.manifest(id, type, p.packageName, compression, finalEntries, upload?.`object`)
                    val displayBytes = manifest.chainBytes()

                    var grant: SnapshotCommitCoordinator.ResumeGrant? = null
                    var preCompressedManifest: File? = null
                    if (upload != null) {
                        stage = "persist-v1-checkpoint"
                        val now = System.currentTimeMillis()
                        val slotDir = cpStore.slotDir(slotKey)
                        val manifestSpool = File(slotDir, SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
                        val (manifestSize, manifestSha256) = cpStore.writeSpoolAndHash(manifestSpool) { out ->
                            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
                        }
                        preCompressedManifest = manifestSpool
                        val record = SnapshotCheckpointStore.Record(
                            cloudName = cloudName,
                            remotePath = remote,
                            packageName = p.packageName,
                            userId = p.userId,
                            dataType = type.type,
                            mode = SnapshotCheckpointStore.MODE_V1,
                            createdAt = now,
                            updatedAt = now,
                            expiresAt = cpStore.defaultExpiresAt(now),
                            snapshotId = id,
                            expectedHeadId = headId,
                            expectedRepresentationId = representationId,
                            compressionType = compression,
                            sourceDataBytes = bytes,
                            displayBytes = displayBytes,
                            `object` = upload.`object`,
                            md5Text = upload.md5Text,
                            manifestSha256 = manifestSha256,
                            manifestSize = manifestSize,
                        )
                        cpStore.save(slotKey, record)
                        checkpointPersisted = true
                        val uploadProgressTracker = SnapshotUploadProgressTracker(
                            prefix = "Upload",
                            initialUploadedParts = emptyList(),
                            initialTotalParts = upload.`object`.parts.size,
                            onContentChanged = { content ->
                                runCatching {
                                    runBlocking {
                                        task.updateInfo(
                                            type,
                                            OperationState.UPLOADING,
                                            bytes = uploadedBytes,
                                            content = content,
                                        )
                                    }
                                }
                            },
                        )
                        grant = SnapshotCommitCoordinator.ResumeGrant(
                            objectId = upload.`object`.objectId,
                            onPartUploaded = { partName ->
                                cpStore.markPartUploaded(slotKey, partName)
                                uploadProgressTracker.onPartUploaded(partName)
                            },
                            onPartUnconfirmed = { partName ->
                                cpStore.markPartUnconfirmed(slotKey, partName)
                                uploadProgressTracker.onPartUnconfirmed(partName)
                            },
                            onMd5Uploaded = {
                                cpStore.markMd5Uploaded(slotKey)
                                uploadProgressTracker.onMd5Uploaded()
                            },
                            adaptiveResplit = SnapshotCommitCoordinator.AdaptiveResplitConfig(),
                            onAdaptiveResplit = { oldPartName, targetSubPartBytes ->
                                val res = cpStore.replacePartWithSubParts(slotKey, oldPartName, targetSubPartBytes)
                                uploadProgressTracker.onAdaptiveResplit(oldPartName, res.updatedObject.parts.size)
                                SnapshotCommitCoordinator.AdaptiveResplitOutcome(
                                    updatedObject = res.updatedObject,
                                    updatedPartFiles = res.allPartFiles,
                                    subParts = res.subParts,
                                    updatedManifestFile = res.manifestFile,
                                )
                            },
                            onOriginStallRecorded = { originName, absOffset ->
                                cpStore.recordOriginStallOffset(slotKey, originName, absOffset)
                            },
                            onProactivelyResplitOriginRecorded = { originName ->
                                cpStore.recordProactivelyResplitOrigin(slotKey, originName)
                            },
                        )
                        uploadProgressTracker.emitInitial()
                    } else {
                        task.updateInfo(type, OperationState.UPLOADING, bytes = uploadedBytes, content = "Upload")
                    }
                    val job = coroutineContext
                    job.ensureActive()
                    stage = "commit-v1-head"
                    root.assertPackageQuiescence(p.packageName, p.userId)
                    LogUtil.log { "PackagesSnapshotBackupUtil" to "Snapshot commit starting package=${p.packageName} user=${p.userId} type=${type.type} snapshot=$id mode=v1 base=${plan.parent == null} entries=${finalEntries.size} files=${plan.files.size} uploadBytes=$uploadedBytes" }
                    coordinator.commit(
                        manifest = manifest,
                        uploads = uploads,
                        expectedHeadId = headId,
                        previous = previous,
                        publishHead = !deferHeadPublish,
                        resumeGrant = grant,
                        preCompressedManifestFile = preCompressedManifest,
                    ) { progress ->
                        LogUtil.log { "PackagesSnapshotBackupUtil" to "Snapshot commit progress package=${p.packageName} user=${p.userId} type=${type.type} snapshot=$id: $progress" }
                        job.ensureActive()
                    }
                    p.setDataBytes(type, bytes)
                    p.setDisplayBytes(type, displayBytes)
                    if (checkpointPersisted) {
                        if (deferHeadPublish) {
                            // 保持 checkpointPersisted=true，避免 finally 在批次 head 发布前误删断点；
                            // 由 BackupServiceCloudImpl.onPackageBackupCommit 发布成功后统一清理。
                            onCheckpointStaged(slotKey)
                        } else {
                            deleteSlotStrict(cpStore, slotKey)
                            checkpointPersisted = false
                        }
                    }
                    task.updateInfo(type, OperationState.DONE, bytes = uploadedBytes, content = "100%",
                        log = "Snapshot $id base=${plan.parent == null} files=${plan.files.size} uploadedBytes=$uploadedBytes " +
                            "moves=${plan.moves.size} deleted=${plan.tombstones.size} retries=${stable.retries} $stats")
                    if (deferHeadPublish) PendingHeadUpdate(type.type, id, null) else null
                }
            } catch (e: CancellationException) {
                if (checkpointPersisted) {
                    runCatching { cpStore.recordFailure(slotKey, "Cancelled: ${e.message}") }
                    LogUtil.log {
                        "PackagesSnapshotBackupUtil" to "R2 preserved checkpoint after cancellation package=${p.packageName} user=${p.userId} type=${type.type} slot=$slotKey"
                    }
                }
                throw e
            } catch (e: Throwable) {
                if (checkpointPersisted) {
                    runCatching { cpStore.recordFailure(slotKey, e.message ?: e.javaClass.simpleName) }
                }
                val preservedNote = if (checkpointPersisted) {
                    val saved = cpStore.loadBySlotKey(slotKey)?.record
                    val fixedOffsetHint = if (e is com.xayah.core.util.UploadFixedOffsetStallException) {
                        "\nFixed-offset stall hint: if using plaintext http://, disable phone VPN (or bypass LAN IP) or switch WebDAV URL to https:// (enable Insecure option for self-signed certs) and rerun to resume this exact checkpoint; if https:// still stalls at the same offset, check OpenList host antivirus/real-time scanner (exclude OpenList temp dir) and OpenList server logs."
                    } else ""
                    if (saved != null) {
                        "\nR2 checkpoint preserved under filesDir (${saved.uploadedParts.size}/${saved.`object`.parts.size} parts uploaded); rerun to resume or discard in Setup/Settings.$fixedOffsetHint"
                    } else {
                        "\nR2 checkpoint expired or unavailable under filesDir; next run will start a fresh backup.$fixedOffsetHint"
                    }
                } else ""
                val failure = snapshotBackupFailureLog(p.packageName, p.userId, type.type, id, stage, source, e) + "\n$stats$preservedNote"
                LogUtil.log { "PackagesSnapshotBackupUtil" to failure }
                task.updateInfo(type, OperationState.ERROR, log = failure, content = "")
                null
            } finally {
                try {
                    // 仅清理未落盘 checkpoint 的失败打包暂存；已落盘的 R2 checkpoint 保留供跨次续传
                    if (!checkpointPersisted && stagingCreatedForFreshRun) {
                        deleteSlotStrict(cpStore, slotKey)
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
