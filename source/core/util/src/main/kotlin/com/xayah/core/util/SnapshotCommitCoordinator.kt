package com.xayah.core.util

import java.io.File
import java.io.FileInputStream
import java.io.IOException
import java.io.InterruptedIOException
import java.io.OutputStream
import java.security.MessageDigest
import java.util.concurrent.ConcurrentHashMap

open class SnapshotStoreException(message: String) : IOException(message)

/**
 * R2 续传入口校验发现本地 checkpoint 暂存分卷或 manifest/catalog 已被篡改或损坏时抛出。
 * 上层可据此安全作废受损断点并回退到全新扫描打包，同时与普通远端网络错误清晰区分。
 */
class CheckpointLocalCorruptionException(message: String) : SnapshotStoreException(message)

/**
 * 快照提交协调器。
 *
 * 提交顺序严格固定：
 *   对象分卷 → `.md5` sidecar → 核对远端分卷集合和大小 → snapshot manifest → 最后 head
 *
 * 任一步失败都会抛出异常；在 head 写入前失败时旧 head 完全不受影响。
 * 已存在的对象目录只做严格校验、绝不覆盖（对象不可变）。
 */
class SnapshotCommitCoordinator(
    private val store: SnapshotRemoteStore,
    private val baseDir: String,
) {
    data class UploadObject(
        val `object`: FileSnapshotChainUtil.SnapshotObject,
        /** 分卷文件名 → 本地文件 */
        val partFiles: Map<String, File>,
        /** `.md5` sidecar 文本，允许 `md5sum` 的 `<hash>  <name>` 形式 */
        val md5Text: String,
        /** 调用方已在打包校验阶段单遍流式计算并核对过 MD5，上传前不再全量重读分卷。 */
        val preverifiedMd5: Boolean = false,
    )

    /**
     * 停滞后自适应单卷重切策略参数（后端无关，默认保持 1GiB/512MiB，仅在实测同位反复停滞时触发）。
     */
    data class AdaptiveResplitConfig(
        val minSubPartBytes: Long = DEFAULT_MIN_SUB_PART_BYTES,
        val maxSubPartBytes: Long = DEFAULT_MAX_SUB_PART_BYTES,
        val alignBytes: Long = DEFAULT_ALIGN_BYTES,
        val maxSubPartsPerSplit: Int = DEFAULT_MAX_SUB_PARTS_PER_SPLIT,
        val maxResplitDepth: Int = DEFAULT_MAX_RESPLIT_DEPTH,
        val minMidStreamStallBytes: Long = SnapshotRemoteStore.UploadOptions.DEFAULT_MIN_MID_STREAM_STALL_BYTES,
        val repeatedStallAbortThreshold: Int = SnapshotRemoteStore.UploadOptions.DEFAULT_REPEATED_STALL_ABORT_THRESHOLD,
        val sessionLearnThreshold: Int = DEFAULT_SESSION_LEARN_THRESHOLD,
    ) {
        companion object {
            const val DEFAULT_MIN_SUB_PART_BYTES: Long = 128L * 1024L * 1024L // 128 MiB
            const val DEFAULT_MAX_SUB_PART_BYTES: Long = 512L * 1024L * 1024L // 512 MiB
            const val DEFAULT_ALIGN_BYTES: Long = 16L * 1024L * 1024L         // 16 MiB
            const val DEFAULT_MAX_SUB_PARTS_PER_SPLIT: Int = 8
            const val DEFAULT_MAX_RESPLIT_DEPTH: Int = 2
            const val DEFAULT_SESSION_LEARN_THRESHOLD: Int = 2
        }
    }

    data class AdaptiveResplitOutcome(
        val updatedObject: FileSnapshotChainUtil.SnapshotObject,
        val updatedPartFiles: Map<String, File>,
        val subParts: List<FileSnapshotChainUtil.ObjectPart>,
        val updatedManifestFile: File? = null,
    )

    /**
     * 仅由本机持久化 R2 checkpoint 授予的受控续传凭证。
     *
     * 安全边界：只有当远端未引用目录的 objectId 严格等于 [objectId] 时才允许跳过已传卷或清理己方残卷；
     * 任何未知未引用目录一律保持拒绝、零删除。
     */
    data class ResumeGrant(
        val objectId: String,
        val uploadedParts: Set<String> = emptySet(),
        val md5Uploaded: Boolean = false,
        val onPartUploaded: (partName: String) -> Unit = {},
        val onPartUnconfirmed: (partName: String) -> Unit = {},
        val onMd5Uploaded: () -> Unit = {},
        val adaptiveResplit: AdaptiveResplitConfig? = null,
        val onAdaptiveResplit: ((oldPartName: String, targetSubPartBytes: Long) -> AdaptiveResplitOutcome)? = null,
        val initialOriginStallAbsOffsets: Map<String, Long> = emptyMap(),
        val onOriginStallRecorded: (originPartName: String, absOriginOffset: Long) -> Unit = { _, _ -> },
        val initialProactivelyResplitOrigins: Set<String> = emptySet(),
        val onProactivelyResplitOriginRecorded: (originPartName: String) -> Unit = {},
    )

    private fun join(vararg parts: String): String {
        val head = baseDir.trimEnd('/')
        val tail = parts.joinToString("/") { it.trim('/') }
        return if (head.isEmpty()) tail else "$head/$tail"
    }

    fun headPath(): String = join(FileSnapshotChainUtil.headRelativePath())
    fun manifestPath(snapshotId: String): String = join(FileSnapshotChainUtil.snapshotRelativePath(snapshotId))
    fun objectDir(objectId: String): String = join(FileSnapshotChainUtil.objectRelativePath(objectId))

    /** 严格读取 head；不存在返回 null，存在但损坏则抛异常。 */
    fun readHead(): FileSnapshotChainUtil.SnapshotHead? {
        val path = headPath()
        val text = store.readTextStrict(path) ?: return null
        return FileSnapshotChainUtil.parseHead(text)
            ?: throw SnapshotStoreException("Invalid snapshot head: $path")
    }

    /** 严格读取 manifest；不存在返回 null，存在但损坏则抛异常。 */
    fun readManifest(snapshotId: String): FileSnapshotChainUtil.SnapshotManifest? {
        val path = manifestPath(snapshotId)
        val input = store.openInputStreamStrict(path) ?: return null
        val manifest = ManifestCompression.openDecodedReader(input).buffered().use(FileSnapshotChainUtil::readManifest)
        if (manifest == null || manifest.snapshotId != snapshotId) throw SnapshotStoreException("Invalid snapshot manifest: $path")
        return manifest
    }

    /**
     * 从 [snapshotId] 沿 parentSnapshotId 读取完整链，返回按时间顺序（base 最早）排列的清单。
     * 任何缺失、损坏、循环引用都会抛异常。
     */
    fun readChain(snapshotId: String): List<FileSnapshotChainUtil.SnapshotManifest> {
        val reversed = mutableListOf<FileSnapshotChainUtil.SnapshotManifest>()
        val seen = mutableSetOf<String>()
        var current: String? = snapshotId
        while (current != null) {
            if (!seen.add(current)) throw SnapshotStoreException("Snapshot parent cycle at $current")
            val manifest = readManifest(current)
                ?: throw SnapshotStoreException("Missing snapshot manifest: $current")
            reversed += manifest
            current = manifest.parentSnapshotId
        }
        reversed.reverse()
        val dataType = reversed.first().dataType
        reversed.forEach {
            if (it.dataType != dataType) throw SnapshotStoreException("Snapshot chain dataType mismatch: ${it.snapshotId}")
        }
        return reversed
    }

    // Daily backup never opens a remote part or sidecar, even for a newly uploaded object.
    internal fun verifyLayout(obj: FileSnapshotChainUtil.SnapshotObject) {
        val dir = objectDir(obj.objectId)
        val entries = store.listEntriesStrict(dir)
            ?: throw SnapshotStoreException("Missing remote object directory: $dir")
        val byName = entries.associateBy { it.name }
        if (byName.size != entries.size) throw SnapshotStoreException("Duplicate remote entries in $dir")
        if (entries.any { it.isDirectory }) throw SnapshotStoreException("Unexpected directory inside object $dir")

        val sidecarName = "${obj.archiveName}.md5"
        val expectedNames = obj.parts.map { it.name }.toSet() + sidecarName
        val actualNames = byName.keys
        if (actualNames != expectedNames) {
            val missing = expectedNames - actualNames
            val extra = actualNames - expectedNames
            throw SnapshotStoreException(
                "Object ${obj.objectId} file set mismatch" +
                    (if (missing.isNotEmpty()) " missing=${missing.sorted()}" else "") +
                    (if (extra.isNotEmpty()) " extra=${extra.sorted()}" else "")
            )
        }
        obj.parts.forEach { part ->
            val actual = byName.getValue(part.name)
            if (actual.isDirectory || actual.size != part.size) {
                throw SnapshotStoreException(
                    "Object ${obj.objectId} part size mismatch: ${part.name} expected=${part.size} actual=${actual.size}"
                )
            }
        }
        val sidecar = byName.getValue(sidecarName)
        if (sidecar.isDirectory || sidecar.size <= 0L) {
            throw SnapshotStoreException("Object ${obj.objectId} md5 sidecar is empty")
        }
    }

    /** Restore and explicit integrity checks stream each part in order, including its actual bytes. */
    fun verifyObjectRemote(
        obj: FileSnapshotChainUtil.SnapshotObject,
        compressionType: String,
        sink: OutputStream? = null,
        onRead: (Long, Long) -> Unit = { _, _ -> },
    ) {
        verifyLayout(obj)
        val dir = objectDir(obj.objectId)
        val sidecarName = "${obj.archiveName}.md5"
        val sidecarText = store.readTextStrict("$dir/$sidecarName")
            ?: throw SnapshotStoreException("Missing md5 sidecar: $dir/$sidecarName")
        val validation = FileSnapshotChainUtil.validateObjectAgainstRemote(
            obj = obj,
            remoteFileSizes = obj.parts.associate { it.name to it.size },
            md5SidecarText = sidecarText,
            compressionType = compressionType,
        )
        if (!validation.ok) {
            throw SnapshotStoreException("Object ${obj.objectId} remote validation failed: ${validation.errors.joinToString("; ")}")
        }

        // sidecar 只是声明值，必须实际读取分卷字节验证内容。MD5 针对“按 manifest 顺序拼接”的
        // 完整逻辑对象计算；逐卷 MD5 无法等价合并，因此使用同一个 MessageDigest 连续喂入。
        val actualMd5 = remoteObjectMd5(dir, obj, sink, onRead)
        if (!actualMd5.equals(obj.md5, ignoreCase = true)) {
            throw SnapshotStoreException(
                "Object ${obj.objectId} remote content md5 mismatch: actual=$actualMd5 expected=${obj.md5}"
            )
        }
    }

    private fun remoteObjectMd5(
        dir: String,
        obj: FileSnapshotChainUtil.SnapshotObject,
        sink: OutputStream?,
        onRead: (Long, Long) -> Unit,
    ): String {
        val digest = MessageDigest.getInstance("MD5")
        val buffer = ByteArray(64 * 1024)
        var totalRead = 0L
        obj.parts.forEach { part ->
            val path = "$dir/${part.name}"
            val input = store.openInputStreamStrict(path)
                ?: throw SnapshotStoreException("Missing remote object part: $path")
            var partRead = 0L
            input.use { stream ->
                while (true) {
                    val read = stream.read(buffer)
                    if (read < 0) break
                    if (read == 0) continue
                    if (read > part.size - partRead) throw SnapshotStoreException("Oversized part: $path")
                    sink?.write(buffer, 0, read)
                    digest.update(buffer, 0, read)
                    partRead += read
                    totalRead += read
                    onRead(totalRead, obj.totalSize)
                }
            }
            if (partRead != part.size) {
                throw SnapshotStoreException(
                    "Object ${obj.objectId} remote part read mismatch: ${part.name} expected=${part.size} actual=$partRead"
                )
            }
        }
        if (totalRead != obj.totalSize) {
            throw SnapshotStoreException(
                "Object ${obj.objectId} remote total read mismatch: expected=${obj.totalSize} actual=$totalRead"
            )
        }
        return hex(digest.digest())
    }

    /** 严格读取 snapshots 目录下全部清单；目录不存在返回空列表，任何异常条目或坏清单都抛错。 */
    private fun readAllManifests(): List<FileSnapshotChainUtil.SnapshotManifest> {
        val dir = join(FileSnapshotChainUtil.SNAPSHOTS_DIR)
        val entries = store.listEntriesStrict(dir) ?: return emptyList()
        return entries.map { entry ->
            if (entry.isDirectory || !entry.name.endsWith(".json")) {
                throw SnapshotStoreException("Unexpected entry in snapshots dir: ${entry.name}")
            }
            val id = entry.name.removeSuffix(".json")
            val manifest = readManifest(id)
                ?: throw SnapshotStoreException("Snapshot manifest vanished: $id")
            manifest
        }
    }

    /** The latest manifest already contains every base/delta reference, including metadata-only steps. */
    fun verifyBackupMetadata(manifest: FileSnapshotChainUtil.SnapshotManifest) {
        if (!FileSnapshotChainUtil.validateManifest(manifest).ok) throw SnapshotStoreException("Invalid snapshot")
        val ids = manifest.ancestorIds ?: listOfNotNull(manifest.parentSnapshotId)
        val available = store.listEntriesStrict(join(FileSnapshotChainUtil.SNAPSHOTS_DIR))
            ?.filter { !it.isDirectory && it.size > 0 }?.map { it.name }?.toHashSet().orEmpty()
        for (id in ids + manifest.snapshotId) {
            if ("$id.json" !in available) throw SnapshotStoreException("Missing snapshot manifest: $id")
        }
        verifyLayout(manifest.base)
        manifest.deltaSteps.forEach { step -> step.`object`?.let(::verifyLayout) }
    }

    /** Check all retained manifests, including versions before a rebase. Keep only references in RAM. */
    fun verifyHistory(checkActive: () -> Unit = {}): Long {
        val head = readHead() ?: throw SnapshotStoreException("Missing snapshot head: $baseDir")
        val entries = store.listEntriesStrict(join(FileSnapshotChainUtil.SNAPSHOTS_DIR)).orEmpty()
        val parents = mutableMapOf<String, String?>()
        val types = mutableMapOf<String, String>()
        val objects = mutableMapOf<String, FileSnapshotChainUtil.SnapshotObject>()
        var bytes = 0L
        for (entry in entries) {
            checkActive()
            if (entry.isDirectory || !entry.name.endsWith(".json")) throw SnapshotStoreException("Invalid manifest name")
            val id = entry.name.removeSuffix(".json")
            val m = readManifest(id) ?: throw SnapshotStoreException("Missing snapshot: $id")
            parents[id] = m.parentSnapshotId
            types[id] = m.dataType
            for (obj in listOf(m.base) + m.deltaSteps.mapNotNull { it.`object` }) {
                val prior = objects.put(obj.objectId, obj)
                if (prior == null) {
                    checkActive()
                    verifyObjectRemote(obj, m.compressionType) { _, _ -> checkActive() }
                    bytes = Math.addExact(bytes, obj.totalSize)
                } else if (prior != obj) throw SnapshotStoreException("Conflicting object: ${obj.objectId}")
            }
        }
        val logicalStore = PackageLogicalSnapshotStore(store, baseDir)
        val representations = mutableMapOf<String, Pair<String, String>>()
        val catalogRefs = mutableMapOf<String, PackageLogicalSnapshot.CatalogRef>()
        val representationEntries = store.listEntriesStrict(join(PackageLogicalSnapshot.REPRESENTATIONS_DIR)).orEmpty()
        if (representationEntries.map { it.name }.distinct().size != representationEntries.size ||
            representationEntries.any { it.isDirectory || !(it.name.endsWith(".json") || it.name.endsWith(".sha256")) }) {
            throw SnapshotStoreException("Invalid representation directory")
        }
        for (entry in representationEntries.filter { it.name.endsWith(".json") }) {
            checkActive()
            val rep = entry.name.removeSuffix(".json")
            val manifest = logicalStore.readRepresentation(rep) ?: throw SnapshotStoreException("Missing representation: $rep")
            logicalStore.verifyBackupMetadata(manifest)
            PackageLogicalSnapshot.replayPlan(manifest) { ref ->
                checkActive()
                val known = catalogRefs.putIfAbsent(ref.objectId, ref)
                if (known != null && known != ref) throw SnapshotStoreException("Conflicting member catalog: ${ref.objectId}")
                logicalStore.readCatalog(ref)
            }
            representations[rep] = manifest.dataType to manifest.snapshotId
            for (obj in manifest.objects) {
                val prior = objects.put(obj.objectId, obj)
                if (prior == null) {
                    checkActive()
                    verifyObjectRemote(obj, manifest.compressionType) { _, _ -> checkActive() }
                    bytes = Math.addExact(bytes, obj.totalSize)
                } else if (prior != obj) throw SnapshotStoreException("Conflicting object: ${obj.objectId}")
            }
        }
        if (head.snapshots.isEmpty() || head.snapshots.any { (type, snapshotId) ->
                val rep = head.representations[type]
                if (rep == null) types[snapshotId] != type else representations[rep] != (type to snapshotId)
            }) {
            throw SnapshotStoreException("Invalid snapshot head references: $baseDir")
        }
        val complete = mutableSetOf<String>()
        for ((id, type) in types) {
            val seen = mutableSetOf<String>()
            var current: String? = id
            while (current != null && current !in complete) {
                if (!seen.add(current) || types[current] != type) throw SnapshotStoreException("Broken parent chain: $id")
                current = parents[current]
            }
            complete.addAll(seen)
        }
        return bytes
    }

    private fun verifyManifestObjects(manifest: FileSnapshotChainUtil.SnapshotManifest) {
        val validation = FileSnapshotChainUtil.validateManifest(manifest)
        if (!validation.ok) throw SnapshotStoreException("Invalid manifest: ${validation.errors.joinToString("; ")}")
        val objects = buildList {
            add(manifest.base)
            manifest.deltaSteps.forEach { step -> step.`object`?.let { add(it) } }
        }
        objects.forEach { verifyObjectRemote(it, manifest.compressionType) }
    }

    /** 从最新 snapshotId 读取整条 parent 链，并逐份校验清单及其全部对象。 */
    fun verifyRemoteChain(snapshotId: String) {
        verifiedObjects(snapshotId)
    }

    private fun verifiedObjects(snapshotId: String): Map<String, FileSnapshotChainUtil.SnapshotObject> {
        val verified = mutableMapOf<String, FileSnapshotChainUtil.SnapshotObject>()
        val seen = mutableSetOf<String>()
        var current: String? = snapshotId
        var type: String? = null
        while (current != null) {
            if (!seen.add(current)) throw SnapshotStoreException("Snapshot parent cycle at $current")
            val manifest = readManifest(current) ?: throw SnapshotStoreException("Missing snapshot manifest: $current")
            if (type != null && type != manifest.dataType) throw SnapshotStoreException("Snapshot data type mismatch")
            type = manifest.dataType
            val objects = listOf(manifest.base) + manifest.deltaSteps.mapNotNull { it.`object` }
            for (obj in objects) {
                val previous = verified.put(obj.objectId, obj)
                if (previous == null) verifyObjectRemote(obj, manifest.compressionType)
                else if (previous != obj) throw SnapshotStoreException("Conflicting object: ${obj.objectId}")
            }
            current = manifest.parentSnapshotId
        }
        return verified
    }

    /**
     * 校验整条 manifest 链引用的所有对象在远端都完整存在且严格匹配。
     * 若清单已提交，则从该 snapshotId 沿 parent 读取完整链，避免只验证最新一份而漏掉历史基础包。
     */
    fun verifyChainObjects(manifest: FileSnapshotChainUtil.SnapshotManifest) {
        val validation = FileSnapshotChainUtil.validateManifest(manifest)
        if (!validation.ok) throw SnapshotStoreException("Invalid manifest: ${validation.errors.joinToString("; ")}")
        if (readManifest(manifest.snapshotId) != null) {
            verifyRemoteChain(manifest.snapshotId)
        } else {
            verifyManifestObjects(manifest)
        }
    }

    /**
     * 提交一个新快照。
     *
     * [uploads] 需要包含 manifest 链中所有尚不存在于远端的对象；已存在的对象会被严格校验并复用，
     * 不会再次上传。成功后返回新的 head；任何失败都会抛出，且 head 在最后一步之前不会改变。
     */
    fun commit(
        manifest: FileSnapshotChainUtil.SnapshotManifest,
        uploads: Map<String, UploadObject>,
        expectedHeadId: String? = manifest.parentSnapshotId,
        previous: FileSnapshotChainUtil.SnapshotManifest? = null,
        publishHead: Boolean = true,
        resumeGrant: ResumeGrant? = null,
        preCompressedManifestFile: File? = null,
        onProgress: (String) -> Unit = {},
    ): FileSnapshotChainUtil.SnapshotHead {
        val validation = FileSnapshotChainUtil.validateManifest(manifest)
        if (!validation.ok) throw SnapshotStoreException("Invalid manifest: ${validation.errors.joinToString("; ")}")

        val objects = buildList {
            add(manifest.base)
            manifest.deltaSteps.forEach { step -> step.`object`?.let { add(it) } }
        }
        // Reuse the already parsed immutable manifest. Only HEAD is mutable and rechecked before publication.
        val parent = previous ?: manifest.parentSnapshotId?.let { readManifest(it) }
        if (manifest.parentSnapshotId != null && parent?.snapshotId != manifest.parentSnapshotId) {
            throw SnapshotStoreException("Missing or mismatched parent")
        }
        if (parent != null && (parent.dataType != manifest.dataType || parent.snapshotId != expectedHeadId)) {
            throw SnapshotStoreException("Parent mismatch")
        }
        val verified = if (parent == null) emptyMap() else {
            verifyBackupMetadata(parent)
            (listOf(parent.base) + parent.deltaSteps.mapNotNull { it.`object` }).associateBy { it.objectId }
        }

        // 只有已被任意历史清单引用的对象才允许按不可变对象复用；
        // 未被引用的残留目录只有在严格匹配本机持久化 R2 checkpoint 时才允许受控续传，
        // 任何未知未引用目录继续拒绝覆盖、零删除。
        val referencedObjectIds by lazy { FileSnapshotChainUtil.referencedObjectIds(readAllManifests()) }
        val updatedObjects = mutableMapOf<String, FileSnapshotChainUtil.SnapshotObject>()
        var activePreCompressedManifestFile = preCompressedManifestFile
        objects.forEach { obj ->
            val known = verified[obj.objectId]
            if (known != null) {
                if (known != obj) throw SnapshotStoreException("Changed immutable object: ${obj.objectId}")
                onProgress("Reuse referenced object ${obj.objectId}")
                return@forEach
            }
            val dir = objectDir(obj.objectId)
            val existing = store.listEntriesStrict(dir)
            when {
                existing == null -> {
                    val upload = uploads[obj.objectId]
                        ?: throw SnapshotStoreException("Missing local upload for object ${obj.objectId}")
                    val grant = resumeGrant?.takeIf { it.objectId == obj.objectId }
                    val finalObj = uploadObjectWithResume(
                        obj = obj,
                        upload = upload,
                        existingEntries = null,
                        resumeGrant = grant,
                        onManifestFileUpdated = { activePreCompressedManifestFile = it },
                        onProgress = onProgress,
                    )
                    if (finalObj != obj) updatedObjects[obj.objectId] = finalObj
                }
                obj.objectId in referencedObjectIds -> {
                    onProgress("Reuse referenced object ${obj.objectId}")
                }
                resumeGrant != null && resumeGrant.objectId == obj.objectId -> {
                    val upload = uploads[obj.objectId]
                        ?: throw SnapshotStoreException("Missing local upload for resumed object ${obj.objectId}")
                    val finalObj = uploadObjectWithResume(
                        obj = obj,
                        upload = upload,
                        existingEntries = existing,
                        resumeGrant = resumeGrant,
                        onManifestFileUpdated = { activePreCompressedManifestFile = it },
                        onProgress = onProgress,
                    )
                    if (finalObj != obj) updatedObjects[obj.objectId] = finalObj
                }
                else -> {
                    throw SnapshotStoreException(
                        "Unreferenced remote object already exists; refusing to delete or overwrite: ${obj.objectId}"
                    )
                }
            }
        }

        val effectiveManifest = if (updatedObjects.isEmpty()) {
            manifest
        } else {
            manifest.copy(
                base = updatedObjects[manifest.base.objectId] ?: manifest.base,
                deltaSteps = manifest.deltaSteps.map { step ->
                    val stepObj = step.`object`
                    if (stepObj != null && stepObj.objectId in updatedObjects) {
                        step.copy(`object` = updatedObjects.getValue(stepObj.objectId))
                    } else {
                        step
                    }
                },
            )
        }
        val effectiveObjects = buildList {
            add(effectiveManifest.base)
            effectiveManifest.deltaSteps.forEach { step -> step.`object`?.let { add(it) } }
        }
        effectiveObjects.filterNot { it.objectId in verified }.forEach(::verifyLayout)

        val manifestRemotePath = manifestPath(effectiveManifest.snapshotId)
        if (store.existsStrict(manifestRemotePath)) {
            val existingManifest = readManifest(effectiveManifest.snapshotId)
                ?: throw SnapshotStoreException("Existing snapshot manifest unreadable: $manifestRemotePath")
            val sameManifest = existingManifest == effectiveManifest || (
                existingManifest.copy(entries = emptyList()) == effectiveManifest.copy(entries = emptyList()) &&
                    existingManifest.entries.sortedBy { it.path } == effectiveManifest.entries.sortedBy { it.path }
                )
            if (!sameManifest) {
                throw SnapshotStoreException("Immutable snapshot manifest already exists with different content: $manifestRemotePath")
            }
            onProgress("Reused identical committed manifest ${effectiveManifest.snapshotId}")
        } else {
            onProgress("Compressing and uploading manifest ${effectiveManifest.snapshotId} entries=${effectiveManifest.entries.size}")
            val manifestSpool = activePreCompressedManifestFile
            if (manifestSpool != null && manifestSpool.isFile) {
                store.writeNewBytesStreamStrict(manifestRemotePath, ManifestCompression.CONTENT_TYPE_ZSTD) { out ->
                    manifestSpool.inputStream().use { it.copyTo(out) }
                }
            } else {
                store.writeNewBytesStreamStrict(manifestRemotePath, ManifestCompression.CONTENT_TYPE_ZSTD) { out ->
                    ManifestCompression.writeCompressedUtf8(out) { FileSnapshotChainUtil.writeManifest(effectiveManifest, it) }
                }
            }
            // WebDAV writeNewTextStreamStrict verifies Content-Length with PROPFIND/HEAD. Check publication
            // without downloading a second, potentially very large, copy of the new manifest.
            if (!store.existsStrict(manifestRemotePath)) throw SnapshotStoreException("Missing new manifest")
            onProgress("Committed manifest ${effectiveManifest.snapshotId}")
        }

        return publishSingleHeadV1(
            dataType = manifest.dataType,
            snapshotId = manifest.snapshotId,
            expectedHeadId = expectedHeadId,
            publishHead = publishHead,
            onProgress = onProgress,
        )
    }

    /**
     * R2 跨次断点续传（v1）：无需重新扫描源目录或将 80w 条目清单载入内存。
     *
     * 安全不变量：
     * - 若远端 head 已不再等于 [record.expectedHeadId]，抛出 [CheckpointHeadMismatchException]，绝不覆盖新链；
     * - 仅允许对严格匹配 [record.object.objectId] 的远端目录按 1 次 `listEntriesStrict` 批量跳过已传卷；
     * - 远端出现未知额外文件或子目录时保守中止、零删除；
     * - 补完剩余卷 → 补 `.md5` → `verifyLayout` → 上传预压缩 manifest → CAS 发布 head。
     */
    fun commitFromCheckpoint(
        record: SnapshotCheckpointStore.Record,
        upload: UploadObject,
        compressedManifestFile: File,
        resumeGrant: ResumeGrant,
        publishHead: Boolean = true,
        onProgress: (String) -> Unit = {},
    ): FileSnapshotChainUtil.SnapshotHead {
        require(record.mode == SnapshotCheckpointStore.MODE_V1) {
            "Expected v1 checkpoint mode, actual=${record.mode}"
        }
        require(resumeGrant.objectId == record.`object`.objectId && upload.`object` == record.`object`) {
            "Checkpoint objectId mismatch"
        }
        if (!compressedManifestFile.isFile || compressedManifestFile.length() != record.manifestSize) {
            throw CheckpointLocalCorruptionException(
                "Local compressed manifest spool missing or size mismatch: ${compressedManifestFile.path}"
            )
        }

        val currentHead = readHead()
        if (currentHead?.snapshots?.get(record.dataType) == record.snapshotId &&
            currentHead.representations[record.dataType] == null
        ) {
            onProgress("Resume: snapshot ${record.snapshotId} already published in head (idempotent)")
            return currentHead
        }
        val currentHeadId = currentHead?.snapshots?.get(record.dataType)
        val currentRepId = currentHead?.representations?.get(record.dataType)
        if (currentHeadId != record.expectedHeadId || currentRepId != record.expectedRepresentationId) {
            throw CheckpointHeadMismatchException(
                "Remote head changed since checkpoint created: expected=${record.expectedHeadId}/${record.expectedRepresentationId} actual=$currentHeadId/$currentRepId"
            )
        }
        if (record.expectedRepresentationId != null) {
            val expectedRepPath = PackageLogicalSnapshotStore(store, baseDir)
                .representationPath(record.expectedRepresentationId)
            if (!store.existsStrict(expectedRepPath)) {
                throw CheckpointHeadMismatchException(
                    "Expected parent representation missing on remote: ${record.expectedRepresentationId}"
                )
            }
        } else if (record.expectedHeadId != null && !store.existsStrict(manifestPath(record.expectedHeadId))) {
            throw CheckpointHeadMismatchException("Expected parent manifest missing on remote: ${record.expectedHeadId}")
        }
        val actualManifestSha = try {
            SnapshotCheckpointStore.sha256File(compressedManifestFile)
        } catch (e: InterruptedIOException) {
            throw e
        } catch (e: IOException) {
            throw CheckpointLocalCorruptionException("Failed to hash local compressed manifest spool: ${e.message}")
        }
        if (!actualManifestSha.equals(record.manifestSha256, ignoreCase = true)) {
            throw CheckpointLocalCorruptionException("Local compressed manifest spool SHA-256 mismatch: ${compressedManifestFile.path}")
        }

        val obj = record.`object`
        val dir = objectDir(obj.objectId)
        val existing = store.listEntriesStrict(dir)
        var activeManifestFile = compressedManifestFile
        var manifestFileSynced = true
        val effectiveObj = uploadObjectWithResume(
            obj = obj,
            upload = upload.copy(preverifiedMd5 = false),
            existingEntries = existing,
            resumeGrant = resumeGrant,
            forceVerifyMd5 = true,
            onManifestFileUpdated = { updated ->
                if (updated != null) {
                    activeManifestFile = updated
                    manifestFileSynced = true
                } else {
                    manifestFileSynced = false
                }
            },
            onProgress = onProgress,
        )
        if (effectiveObj != obj && !manifestFileSynced) {
            throw SnapshotStoreException(
                "Adaptive re-split updated object ${effectiveObj.objectId} without an updated manifest spool"
            )
        }
        verifyLayout(effectiveObj)

        val manifestRemotePath = manifestPath(record.snapshotId)
        if (store.existsStrict(manifestRemotePath)) {
            val remoteManifest = readManifest(record.snapshotId)
                ?: throw SnapshotStoreException("Existing resumed snapshot manifest unreadable: $manifestRemotePath")
            val remoteObj = (listOf(remoteManifest.base) + remoteManifest.deltaSteps.mapNotNull { it.`object` })
                .firstOrNull { it.objectId == effectiveObj.objectId }
            val isBaseObject = remoteManifest.base.objectId == effectiveObj.objectId &&
                remoteManifest.deltaSteps.isEmpty()
            val parentMatches = if (isBaseObject) {
                remoteManifest.parentSnapshotId == null
            } else {
                remoteManifest.parentSnapshotId == record.expectedHeadId
            }
            if (remoteManifest.snapshotId != record.snapshotId ||
                remoteManifest.dataType != record.dataType ||
                !parentMatches ||
                remoteManifest.compressionType != record.compressionType ||
                remoteObj != effectiveObj
            ) {
                throw SnapshotStoreException("Existing resumed snapshot manifest mismatch: $manifestRemotePath")
            }
            onProgress("Resume: reused already-uploaded manifest ${record.snapshotId}")
        } else {
            onProgress("Resume: uploading pre-compressed manifest ${record.snapshotId} (${activeManifestFile.length()} bytes)")
            store.writeNewBytesStreamStrict(manifestRemotePath, ManifestCompression.CONTENT_TYPE_ZSTD) { out ->
                activeManifestFile.inputStream().use { it.copyTo(out) }
            }
            if (!store.existsStrict(manifestRemotePath)) throw SnapshotStoreException("Missing new manifest")
            onProgress("Resume: committed manifest ${record.snapshotId}")
        }

        return publishSingleHeadV1(
            dataType = record.dataType,
            snapshotId = record.snapshotId,
            expectedHeadId = record.expectedHeadId,
            publishHead = publishHead,
            checkExpectedRepresentation = true,
            expectedRepresentationId = record.expectedRepresentationId,
            onProgress = onProgress,
        )
    }

    private fun publishSingleHeadV1(
        dataType: String,
        snapshotId: String,
        expectedHeadId: String?,
        publishHead: Boolean,
        checkExpectedRepresentation: Boolean = false,
        expectedRepresentationId: String? = null,
        onProgress: (String) -> Unit,
    ): FileSnapshotChainUtil.SnapshotHead = synchronized(lockFor(baseDir)) {
        val oldHead = readHead()
        if (oldHead?.snapshots?.get(dataType) == snapshotId &&
            oldHead.representations[dataType] == null
        ) {
            onProgress("Snapshot $snapshotId already published in head (idempotent)")
            return@synchronized oldHead
        }
        if (oldHead?.snapshots?.get(dataType) != expectedHeadId ||
            (checkExpectedRepresentation && oldHead?.representations?.get(dataType) != expectedRepresentationId)
        ) {
            throw CheckpointHeadMismatchException("Snapshot head changed during backup")
        }
        val newHead = FileSnapshotChainUtil.SnapshotHead(
            schemaVersion = oldHead?.schemaVersion ?: FileSnapshotChainUtil.SCHEMA_VERSION,
            snapshots = (oldHead?.snapshots ?: emptyMap()) + (dataType to snapshotId),
            representations = (oldHead?.representations ?: emptyMap()) - dataType,
        )
        val headValidation = FileSnapshotChainUtil.validateHead(newHead)
        if (!headValidation.ok) throw SnapshotStoreException("Invalid head: ${headValidation.errors.joinToString("; ")}")
        if (!publishHead) {
            onProgress("Staged snapshot $snapshotId for batch head publication")
            return@synchronized newHead
        }
        onProgress("Publishing snapshot head")
        try {
            store.replaceTextIfMatchStrict(
                headPath(),
                oldHead?.let(FileSnapshotChainUtil::serializeHead),
                FileSnapshotChainUtil.serializeHead(newHead),
            )
            val headReadBack = readHead()
                ?: throw SnapshotStoreException("Head missing after write: ${headPath()}")
            if (headReadBack != newHead) {
                throw SnapshotStoreException("Head read-back mismatch for dataType=$dataType")
            }
        } catch (failure: Exception) {
            try {
                rollbackHeadIfSafe(newHead, oldHead, onProgress)
            } catch (rollback: Exception) {
                failure.addSuppressed(rollback)
                onProgress("Head rollback deferred: ${rollback.message}; old objects/manifests remain available")
            }
            throw failure
        }
        onProgress("Committed head -> $snapshotId")
        newHead
    }

    /**
     * Atomically publishes multiple staged DataType updates into a single `head` transition.
     * Ensures cross-DataType atomicity: either all updated DataTypes become visible together,
     * or the previous `head` remains intact.
     */
    fun publishBatchHead(
        expectedHead: FileSnapshotChainUtil.SnapshotHead?,
        updates: List<PendingHeadUpdate>,
        onProgress: (String) -> Unit = {},
    ): FileSnapshotChainUtil.SnapshotHead = synchronized(lockFor(baseDir)) {
        if (updates.isEmpty()) {
            return@synchronized expectedHead ?: FileSnapshotChainUtil.SnapshotHead(
                schemaVersion = FileSnapshotChainUtil.SCHEMA_VERSION,
                snapshots = emptyMap(),
                representations = emptyMap(),
            )
        }
        val oldHead = readHead()
        if (oldHead != expectedHead) {
            throw SnapshotStoreException("Snapshot head changed before batch publication")
        }
        val nextSnapshots = LinkedHashMap(oldHead?.snapshots ?: emptyMap())
        val nextRepresentations = LinkedHashMap(oldHead?.representations ?: emptyMap())
        for (update in updates) {
            nextSnapshots[update.dataType] = update.snapshotId
            if (update.representationId != null) {
                nextRepresentations[update.dataType] = update.representationId
            } else {
                nextRepresentations.remove(update.dataType)
            }
        }
        val newHead = FileSnapshotChainUtil.SnapshotHead(
            schemaVersion = oldHead?.schemaVersion ?: FileSnapshotChainUtil.SCHEMA_VERSION,
            snapshots = nextSnapshots,
            representations = nextRepresentations,
        )
        val headValidation = FileSnapshotChainUtil.validateHead(newHead)
        if (!headValidation.ok) throw SnapshotStoreException("Invalid batch head: ${headValidation.errors.joinToString("; ")}")
        onProgress("Publishing batch snapshot head (${updates.joinToString(",") { it.dataType }})")
        try {
            store.replaceTextIfMatchStrict(
                headPath(),
                oldHead?.let(FileSnapshotChainUtil::serializeHead),
                FileSnapshotChainUtil.serializeHead(newHead),
            )
            val headReadBack = readHead()
                ?: throw SnapshotStoreException("Head missing after batch write: ${headPath()}")
            if (headReadBack != newHead) {
                throw SnapshotStoreException("Batch head read-back mismatch")
            }
        } catch (failure: Exception) {
            try {
                rollbackHeadIfSafe(newHead, oldHead, onProgress)
            } catch (rollback: Exception) {
                failure.addSuppressed(rollback)
                onProgress("Batch head rollback deferred: ${rollback.message}; old objects/manifests remain available")
            }
            throw failure
        }
        onProgress("Committed batch head for ${updates.size} data types")
        newHead
    }

    /** Never undo another valid publication while compensating for a failed local verification. */
    internal fun rollbackHeadIfSafe(
        attempted: FileSnapshotChainUtil.SnapshotHead,
        previous: FileSnapshotChainUtil.SnapshotHead?,
        onProgress: (String) -> Unit,
    ) {
        val actualText = store.readTextStrict(headPath())
        val actual = actualText?.let(FileSnapshotChainUtil::parseHead)
        if (actual == previous && (actualText == null || actual != null)) return
        if (actual != null && actual != attempted) {
            throw SnapshotStoreException("Head changed to another valid publication; refusing rollback: ${headPath()}")
        }
        if (previous == null) {
            throw SnapshotStoreException("No previous head; preserve new metadata and publisher recovery record: ${headPath()}")
        }
        store.replaceTextIfMatchStrict(headPath(), actualText, FileSnapshotChainUtil.serializeHead(previous))
        if (readHead() != previous) throw SnapshotStoreException("Rollback head read-back mismatch: ${headPath()}")
        onProgress("Rolled back head; previous snapshots=${previous.snapshots.size}; no object/manifest deletion")
    }

    internal fun uploadObject(
        obj: FileSnapshotChainUtil.SnapshotObject,
        upload: UploadObject,
        onProgress: (String) -> Unit,
    ): FileSnapshotChainUtil.SnapshotObject {
        return uploadObjectWithResume(obj, upload, existingEntries = null, resumeGrant = null, onProgress = onProgress)
    }

    internal fun uploadObjectWithResume(
        obj: FileSnapshotChainUtil.SnapshotObject,
        upload: UploadObject,
        existingEntries: List<SnapshotRemoteStore.RemoteEntry>?,
        resumeGrant: ResumeGrant?,
        forceVerifyMd5: Boolean = false,
        onManifestFileUpdated: ((File?) -> Unit)? = null,
        onProgress: (String) -> Unit,
    ): FileSnapshotChainUtil.SnapshotObject {
        if (upload.`object` != obj) {
            throw SnapshotStoreException("Upload objectId mismatch: ${upload.`object`.objectId} vs ${obj.objectId}")
        }
        val expectedNames = obj.parts.map { it.name }.toSet()
        if (upload.partFiles.keys != expectedNames) {
            throw SnapshotStoreException("Local part set mismatch for ${obj.objectId}")
        }
        val orderedFiles = obj.parts.map { part ->
            val file = upload.partFiles.getValue(part.name)
            if (!file.isFile) {
                val msg = "Missing local part: ${file.path}"
                if (forceVerifyMd5) throw CheckpointLocalCorruptionException(msg)
                throw SnapshotStoreException(msg)
            }
            if (file.length() != part.size) {
                val msg = "Local part size mismatch: ${part.name} expected=${part.size} actual=${file.length()}"
                if (forceVerifyMd5) throw CheckpointLocalCorruptionException(msg)
                throw SnapshotStoreException(msg)
            }
            file
        }
        if (forceVerifyMd5 || existingEntries != null || !upload.preverifiedMd5) {
            val localMd5 = try {
                combinedMd5(orderedFiles)
            } catch (e: InterruptedIOException) {
                throw e
            } catch (e: IOException) {
                if (forceVerifyMd5) {
                    throw CheckpointLocalCorruptionException(
                        "Failed to read local parts for MD5 verification (${obj.objectId}): ${e.message}"
                    )
                }
                throw e
            }
            if (!localMd5.equals(obj.md5, ignoreCase = true)) {
                val msg = "Local object md5 mismatch for ${obj.objectId}: $localMd5 != ${obj.md5}"
                if (forceVerifyMd5) throw CheckpointLocalCorruptionException(msg)
                throw SnapshotStoreException(msg)
            }
        }
        val sidecarMd5 = FileSnapshotChainUtil.md5Token(upload.md5Text)
        if (sidecarMd5 == null || !sidecarMd5.equals(obj.md5, ignoreCase = true)) {
            val msg = "Local md5 sidecar mismatch for ${obj.objectId}"
            if (forceVerifyMd5) throw CheckpointLocalCorruptionException(msg)
            throw SnapshotStoreException(msg)
        }

        val dir = objectDir(obj.objectId)
        val sidecarName = "${obj.archiveName}.md5"
        val remoteByName: Map<String, SnapshotRemoteStore.RemoteEntry>
        if (existingEntries != null) {
            if (resumeGrant == null || resumeGrant.objectId != obj.objectId) {
                throw SnapshotStoreException(
                    "Unreferenced remote object already exists; refusing to delete or overwrite: ${obj.objectId}"
                )
            }
            if (existingEntries.any { it.isDirectory }) {
                throw SnapshotStoreException("Unexpected directory inside resumed object $dir; refusing to delete")
            }
            val allowedNames = expectedNames + sidecarName
            val supersededParents = supersededResplitParentNames(obj.archiveName, expectedNames)
            val unknownExtra = existingEntries.map { it.name }.toSet() - allowedNames - supersededParents
            if (unknownExtra.isNotEmpty()) {
                throw SnapshotStoreException(
                    "Unknown extra files inside resumed object $dir: ${unknownExtra.sorted()}; refusing to delete or overwrite"
                )
            }
            existingEntries.forEach { entry ->
                if (entry.name in supersededParents) {
                    onProgress(
                        "Resume: cleaning superseded resplit parent remote part ${entry.name} (remoteSize=${entry.size})"
                    )
                    deleteOwnedAndConfirmAbsent("$dir/${entry.name}", "superseded resplit parent remote part")
                }
            }
            remoteByName = existingEntries.filterNot { it.name in supersededParents }.associateBy { it.name }
        } else {
            store.mkdirsStrict(dir)
            remoteByName = emptyMap()
        }

        val resplitConfig = resumeGrant?.adaptiveResplit
        val resplitHandler = resumeGrant?.onAdaptiveResplit
        var currentObj = obj
        var currentPartFiles = upload.partFiles
        val activeParts = obj.parts.toMutableList()
        val inferredLineage = inferPartLineage(currentObj.archiveName, activeParts)
        val partDepths = inferredLineage.partDepths.toMutableMap()
        val partOrigins = inferredLineage.partOrigins.toMutableMap()
        val partOriginOffsets = inferredLineage.partOriginOffsets.toMutableMap()
        val originPartSizes = inferredLineage.originPartSizes.toMutableMap()
        val originStallAbsOffsets = resumeGrant?.initialOriginStallAbsOffsets.orEmpty().toMutableMap()
        val distinctStalledOrigins = linkedSetOf<String>()
        val proactivelyResplitOrigins = resumeGrant?.initialProactivelyResplitOrigins.orEmpty().toMutableSet()
        val confirmedUploadedParts = resumeGrant?.uploadedParts.orEmpty().toMutableSet()
        var sessionLearnedMaxPartBytes: Long? = null

        var uploadedThisRun = 0
        var lastPacedUploadedCount = 0
        var index = 0
        while (index < activeParts.size) {
            val part = activeParts[index]
            val remoteEntry = remoteByName[part.name]
            if (remoteEntry != null) {
                val confirmed = resumeGrant != null &&
                    part.name in confirmedUploadedParts &&
                    remoteEntry.size == part.size
                if (confirmed) {
                    onProgress("Resume: skipping uploaded ${currentObj.objectId} ${index + 1}/${activeParts.size}: ${part.name} (${part.size} bytes)")
                    index++
                    continue
                }
                // 匹配本地 checkpoint 归属证明的残卷或未确认边界卷：定向删除并确认不存在后重传
                onProgress(
                    "Resume: cleaning unconfirmed/partial remote part ${part.name} " +
                        "(remoteSize=${remoteEntry.size}, expected=${part.size})"
                )
                val partRemotePath = "$dir/${part.name}"
                deleteOwnedAndConfirmAbsent(partRemotePath, "partial remote part")
            }
            if (part.name in confirmedUploadedParts) {
                confirmedUploadedParts.remove(part.name)
                resumeGrant?.onPartUnconfirmed?.invoke(part.name)
            }

            val depth = partDepths[part.name] ?: 0
            val learnedCap = sessionLearnedMaxPartBytes
            if (learnedCap != null &&
                resplitConfig != null &&
                resplitHandler != null &&
                depth < resplitConfig.maxResplitDepth &&
                part.size > learnedCap &&
                part.size > resplitConfig.minSubPartBytes
            ) {
                val proactiveTarget = learnedCap.coerceAtLeast(resplitConfig.minSubPartBytes)
                onProgress(
                    "Adaptive proactive re-split for ${part.name} (size=${part.size} > learnedCeiling=$proactiveTarget): " +
                        "splitting before upload to avoid repeated stalls"
                )
                val applied = try {
                    resplitHandler(part.name, proactiveTarget)
                } catch (e: java.util.concurrent.CancellationException) {
                    throw e
                } catch (e: InterruptedIOException) {
                    throw e
                } catch (e: Error) {
                    throw e
                } catch (resplitError: Throwable) {
                    onProgress(
                        "Adaptive proactive re-split skipped for ${part.name}: ${resplitError.message}; trying original part"
                    )
                    null
                }
                if (applied != null) {
                    val origin = partOrigins[part.name] ?: part.name
                    val baseOffset = partOriginOffsets[part.name] ?: 0L
                    proactivelyResplitOrigins.add(origin)
                    runCatching { resumeGrant?.onProactivelyResplitOriginRecorded?.invoke(origin) }
                    onManifestFileUpdated?.invoke(applied.updatedManifestFile)
                    currentObj = applied.updatedObject
                    currentPartFiles = applied.updatedPartFiles
                    activeParts.removeAt(index)
                    activeParts.addAll(index, applied.subParts)
                    var runningOffset = baseOffset
                    applied.subParts.forEach { sub ->
                        partDepths[sub.name] = depth + 1
                        partOrigins[sub.name] = origin
                        partOriginOffsets[sub.name] = runningOffset
                        runningOffset += sub.size
                    }
                    onProgress(
                        "Adaptive proactive re-split ready for ${part.name}: " +
                            "${applied.subParts.size} sub-parts (${applied.subParts.joinToString(",") { "${it.name}:${it.size}" }})"
                    )
                    continue
                }
            }

            val canAdaptiveResplit = resplitConfig != null &&
                resplitHandler != null &&
                depth < resplitConfig.maxResplitDepth &&
                part.size > resplitConfig.minSubPartBytes
            val currentOrigin = partOrigins[part.name] ?: part.name
            val hasPriorOriginStall = currentOrigin in originStallAbsOffsets
            val shouldDetectFixedOffsetStall = resplitConfig != null &&
                depth > 0 &&
                (hasPriorOriginStall || (!canAdaptiveResplit && currentOrigin !in proactivelyResplitOrigins))
            val effectiveMinMidStreamStallBytes = if (depth > 0 && resplitConfig != null) {
                val baseScaled = minOf(resplitConfig.minMidStreamStallBytes, (part.size / 8L).coerceAtLeast(1L))
                minOf(baseScaled, FIXED_OFFSET_MIN_MID_STREAM_STALL_BYTES)
            } else {
                resplitConfig?.minMidStreamStallBytes
                    ?: SnapshotRemoteStore.UploadOptions.DEFAULT_MIN_MID_STREAM_STALL_BYTES
            }
            val uploadOptions = SnapshotRemoteStore.UploadOptions(
                skipInitialExistsCheck = true,
                ownedUnreferencedTarget = true,
                onStatus = onProgress,
                abortOnRepeatedSameOffsetStall = canAdaptiveResplit || shouldDetectFixedOffsetStall,
                minMidStreamStallBytes = effectiveMinMidStreamStallBytes,
                repeatedStallAbortThreshold = resplitConfig?.repeatedStallAbortThreshold
                    ?: SnapshotRemoteStore.UploadOptions.DEFAULT_REPEATED_STALL_ABORT_THRESHOLD,
            )

            if (uploadedThisRun > lastPacedUploadedCount) {
                store.awaitInterPartPacing(uploadedThisRun, onProgress)
                lastPacedUploadedCount = uploadedThisRun
            }
            onProgress("Uploading ${currentObj.objectId} ${index + 1}/${activeParts.size}: ${part.name}")
            try {
                store.uploadNewFileStrict(currentPartFiles.getValue(part.name), dir, uploadOptions)
                uploadedThisRun++
                resumeGrant?.onPartUploaded?.invoke(part.name)
                index++
            } catch (stall: UploadRepeatedStallException) {
                val origin = partOrigins[part.name] ?: part.name
                val originOffset = partOriginOffsets[part.name] ?: 0L
                val originSize = originPartSizes[origin] ?: part.size
                val absOriginOffset = originOffset + stall.stalledAtBytes
                val prevAbsOriginOffset = originStallAbsOffsets[origin]
                if (depth > 0 && prevAbsOriginOffset != null &&
                    (originOffset > 0L || !canAdaptiveResplit) &&
                    isSameAbsoluteOriginStallOffset(prevAbsOriginOffset, absOriginOffset, originSize)
                ) {
                    val delta = kotlin.math.abs(absOriginOffset - prevAbsOriginOffset)
                    val fixedMsg = "Fixed-offset stall detected across re-split for ${part.name} " +
                        "(origin=$origin, originOffset=$originOffset, partStalledAt=${stall.stalledAtBytes}, " +
                        "absOriginOffset=$absOriginOffset, prevAbsOriginOffset=$prevAbsOriginOffset, delta=${delta}B): " +
                        "stall tracks a fixed byte range/content offset rather than a per-file size ceiling; " +
                        "check plaintext HTTP DPI/IPS, VPN LAN bypass, or host antivirus/proxy inspection " +
                        "(switching WebDAV to HTTPS isolates/bypasses plaintext inspection); aborting further re-split"
                    onProgress(fixedMsg)
                    throw UploadFixedOffsetStallException(
                        remotePath = stall.remotePath,
                        stalledAtBytes = stall.stalledAtBytes,
                        expectedBytes = stall.expectedBytes,
                        repeatCount = stall.repeatCount,
                        originPartName = origin,
                        originOffsetBytes = originOffset,
                        absoluteOriginStallOffset = absOriginOffset,
                        previousAbsoluteOriginStallOffset = prevAbsOriginOffset,
                        message = fixedMsg,
                        cause = stall,
                    )
                }
                val activeResplitConfig = resplitConfig
                val activeResplitHandler = resplitHandler
                if (!canAdaptiveResplit || activeResplitConfig == null || activeResplitHandler == null) {
                    if (depth > 0 && activeResplitConfig != null &&
                        (prevAbsOriginOffset != null || origin !in proactivelyResplitOrigins)
                    ) {
                        originStallAbsOffsets[origin] = absOriginOffset
                        runCatching { resumeGrant?.onOriginStallRecorded?.invoke(origin, absOriginOffset) }
                        val fixedMsg = "Fixed-offset stall detected on already-resplit sub-part ${part.name} " +
                            "(depth=$depth, origin=$origin, originOffset=$originOffset, partStalledAt=${stall.stalledAtBytes}, " +
                            "absOriginOffset=$absOriginOffset): cannot split further and repeated identical mid-stream stall confirms " +
                            "a deterministic byte-offset/content stall; check plaintext HTTP DPI/IPS, VPN LAN bypass, " +
                            "or host antivirus/proxy inspection (switching WebDAV to HTTPS isolates/bypasses plaintext inspection); " +
                            "aborting futile retries"
                        onProgress(fixedMsg)
                        throw UploadFixedOffsetStallException(
                            remotePath = stall.remotePath,
                            stalledAtBytes = stall.stalledAtBytes,
                            expectedBytes = stall.expectedBytes,
                            repeatCount = stall.repeatCount,
                            originPartName = origin,
                            originOffsetBytes = originOffset,
                            absoluteOriginStallOffset = absOriginOffset,
                            previousAbsoluteOriginStallOffset = prevAbsOriginOffset ?: absOriginOffset,
                            message = fixedMsg,
                            cause = stall,
                        )
                    }
                    throw stall
                }
                val targetSubPartBytes = computeAdaptiveSubPartSize(
                    partSize = part.size,
                    stalledAtBytes = stall.stalledAtBytes,
                    config = activeResplitConfig,
                ) ?: throw stall

                val partRemotePath = "$dir/${part.name}"
                if (store.existsStrict(partRemotePath)) {
                    deleteOwnedAndConfirmAbsent(partRemotePath, "stalled remote part before adaptive re-split")
                }

                onProgress(
                    "Adaptive re-split triggered for ${part.name} (size=${part.size}, stalledAt=${stall.stalledAtBytes}, " +
                        "absOriginOffset=$absOriginOffset, repeats=${stall.repeatCount}): splitting into <=$targetSubPartBytes-byte sub-parts"
                )
                val applied = try {
                    activeResplitHandler(part.name, targetSubPartBytes)
                } catch (e: java.util.concurrent.CancellationException) {
                    throw e
                } catch (e: InterruptedIOException) {
                    throw e
                } catch (e: Error) {
                    throw e
                } catch (resplitError: Throwable) {
                    onProgress("Adaptive re-split failed for ${part.name}: ${resplitError.message}; preserving checkpoint")
                    stall.addSuppressed(resplitError)
                    throw stall
                }
                originStallAbsOffsets[origin] = absOriginOffset
                runCatching { resumeGrant?.onOriginStallRecorded?.invoke(origin, absOriginOffset) }
                distinctStalledOrigins.add(origin)
                if (distinctStalledOrigins.size >= activeResplitConfig.sessionLearnThreshold) {
                    sessionLearnedMaxPartBytes = minOf(
                        sessionLearnedMaxPartBytes ?: Long.MAX_VALUE,
                        targetSubPartBytes,
                    )
                    onProgress(
                        "Adaptive session ceiling learned after ${distinctStalledOrigins.size} stalled parts: " +
                            "maxPartBytes=$sessionLearnedMaxPartBytes"
                    )
                }
                onManifestFileUpdated?.invoke(applied.updatedManifestFile)
                currentObj = applied.updatedObject
                currentPartFiles = applied.updatedPartFiles
                activeParts.removeAt(index)
                activeParts.addAll(index, applied.subParts)
                var runningOffset = originOffset
                applied.subParts.forEach { sub ->
                    partDepths[sub.name] = depth + 1
                    partOrigins[sub.name] = origin
                    partOriginOffsets[sub.name] = runningOffset
                    runningOffset += sub.size
                }
                onProgress(
                    "Adaptive re-split complete for ${part.name}: " +
                        "${applied.subParts.size} sub-parts (${applied.subParts.joinToString(",") { "${it.name}:${it.size}" }})"
                )
                if (store.existsStrict(partRemotePath)) {
                    deleteOwnedAndConfirmAbsent(partRemotePath, "delayed stalled remote part after adaptive re-split")
                }
            }
        }

        val sidecarPath = "$dir/$sidecarName"
        val expectedSidecarSize = upload.md5Text.toByteArray(Charsets.UTF_8).size.toLong()
        val remoteSidecar = remoteByName[sidecarName]
        if (remoteSidecar != null && remoteSidecar.size == expectedSidecarSize && resumeGrant?.md5Uploaded == true) {
            onProgress("Resume: skipping uploaded md5 sidecar for ${currentObj.objectId}")
        } else {
            if (remoteSidecar != null) {
                deleteOwnedAndConfirmAbsent(sidecarPath, "partial md5 sidecar")
            }
            onProgress("Uploading ${currentObj.objectId} md5 sidecar")
            store.writeNewTextStrict(sidecarPath, upload.md5Text)
            resumeGrant?.onMd5Uploaded?.invoke()
        }

        // commit 在写清单之前统一核对分卷集合和大小。
        return currentObj
    }

    private fun deleteOwnedAndConfirmAbsent(remotePath: String, label: String) {
        store.deleteFileStrict(remotePath)
        val delays = longArrayOf(300L, 1000L, 2000L)
        for (attempt in 0..delays.size) {
            if (!store.existsStrict(remotePath)) return
            if (attempt < delays.size) {
                UploadPacer.interruptibleSleep(delays[attempt])
            }
        }
        throw SnapshotStoreException("Failed to remove $label before resume: $remotePath")
    }

    companion object {
        internal val SNAPSHOT_STORE_LOCK = Any()
        private val rootLocks = ConcurrentHashMap<String, Any>()
        private const val FIXED_OFFSET_STALL_TOLERANCE_BYTES: Long = 8L * 1024L * 1024L
        private const val FIXED_OFFSET_MIN_MID_STREAM_STALL_BYTES: Long = 256L * 1024L
        private val ADAPTIVE_SUBPART_SUFFIX_REGEX = Regex("""(\.s\d{2})+$""")

        internal data class InferredPartLineage(
            val partDepths: Map<String, Int>,
            val partOrigins: Map<String, String>,
            val partOriginOffsets: Map<String, Long>,
            val originPartSizes: Map<String, Long>,
        )

        /**
         * 从当前预期子卷集合反推已被自适应重切取代的祖先父卷名（仅包含不在 [expectedPartNames] 中的严格祖先）。
         * 用于在已持有独占归属证明的 R2 续传恢复期间，定向清理异步延迟落盘的旧父卷残余，避免误判为 unknownExtra 锁死续传。
         */
        internal fun supersededResplitParentNames(
            archiveName: String,
            expectedPartNames: Set<String>,
        ): Set<String> {
            val parents = linkedSetOf<String>()
            val singlePartSplitStem = "${archiveName}${FileSnapshotChainUtil.PART_INFIX.trimEnd('.')}"
            expectedPartNames.forEach { name ->
                var current = name
                while (ADAPTIVE_SUBPART_SUFFIX_REGEX.containsMatchIn(current)) {
                    val stripped = current.substring(0, current.length - 4)
                    val parentName = if (stripped == singlePartSplitStem) archiveName else stripped
                    if (parentName.isNotEmpty() && parentName !in expectedPartNames) {
                        parents.add(parentName)
                    }
                    current = stripped
                }
            }
            return parents
        }

        /**
         * 从当前分卷列表与命名后缀（`.s00` / `.s01.s01` / `.part.s00`）无损还原每个分卷的
         * 重切深度、原始父卷名、相对原始父卷的字节偏移以及原始父卷总大小。
         * 使跨进程 R2 续传（含已重切过的旧版 checkpoint）也能准确保持 `maxResplitDepth` 约束
         * 并识别固定偏移停滞。
         */
        internal fun inferPartLineage(
            archiveName: String,
            parts: List<FileSnapshotChainUtil.ObjectPart>,
        ): InferredPartLineage {
            val partDepths = LinkedHashMap<String, Int>(parts.size)
            val partOrigins = LinkedHashMap<String, String>(parts.size)
            val partOriginOffsets = LinkedHashMap<String, Long>(parts.size)
            val originRunningOffsets = LinkedHashMap<String, Long>()
            val singlePartSplitStem = "${archiveName}${FileSnapshotChainUtil.PART_INFIX.trimEnd('.')}"

            for (part in parts) {
                val match = ADAPTIVE_SUBPART_SUFFIX_REGEX.find(part.name)
                val depth: Int
                val origin: String
                if (match != null) {
                    val suffixChain = match.value
                    depth = suffixChain.length / 4 // each ".sNN" is 4 chars
                    val stem = part.name.substring(0, match.range.first)
                    origin = if (stem == singlePartSplitStem) archiveName else stem
                } else {
                    depth = 0
                    origin = part.name
                }
                val offset = originRunningOffsets[origin] ?: 0L
                partDepths[part.name] = depth
                partOrigins[part.name] = origin
                partOriginOffsets[part.name] = offset
                originRunningOffsets[origin] = offset + part.size
            }
            return InferredPartLineage(
                partDepths = partDepths,
                partOrigins = partOrigins,
                partOriginOffsets = partOriginOffsets,
                originPartSizes = originRunningOffsets,
            )
        }

        /**
         * 判断子卷停滞点折算回原分卷绝对字节偏移后，是否仍命中父卷的同一绝对字节带。
         * 容差取 `min(8 MiB, max(1 KiB, originPartSize / 20))`，足以覆盖 256 KiB 块边界余数与
         * 局域网 TCP 发送窗口抖动（实测 ~85 KiB – 4.75 MiB），同时避免误判真正的单卷大小上限。
         */
        internal fun isSameAbsoluteOriginStallOffset(
            prevAbsOffset: Long,
            currAbsOffset: Long,
            originPartSize: Long,
        ): Boolean {
            val maxRelative = (originPartSize / 20L).coerceAtLeast(1024L)
            val tolerance = minOf(FIXED_OFFSET_STALL_TOLERANCE_BYTES, maxRelative)
            return kotlin.math.abs(currAbsOffset - prevAbsOffset) <= tolerance
        }

        /**
         * 根据原分卷大小 [partSize] 与实测同位停滞点 [stalledAtBytes] 计算自适应子卷目标大小：
         * - 留出 25% 安全余量（`stalledAtBytes * 3 / 4`），向下对齐到 [AdaptiveResplitConfig.alignBytes]；
         * - 限制在 `[minSubPartBytes, min(maxSubPartBytes, partSize / 2)]` 内；
         * - 均匀切分避免尾部碎片，确保所有子卷明显低于实测停滞天花板（例如 1GiB 在 498.5MiB 停滞 → 3×~341MiB）。
         */
        fun computeAdaptiveSubPartSize(
            partSize: Long,
            stalledAtBytes: Long,
            config: AdaptiveResplitConfig = AdaptiveResplitConfig(),
        ): Long? {
            if (partSize <= config.minSubPartBytes || partSize <= 1L) return null
            val upperCap = minOf(config.maxSubPartBytes, partSize / 2L)
            if (upperCap <= 0L) return null
            val effectiveMin = minOf(config.minSubPartBytes, upperCap)
            val rawSafe = if (stalledAtBytes > 0L) (stalledAtBytes * 3L) / 4L else upperCap
            val aligned = if (config.alignBytes > 1L && rawSafe >= config.alignBytes) {
                (rawSafe / config.alignBytes) * config.alignBytes
            } else {
                rawSafe
            }
            val ceiling = aligned.coerceIn(effectiveMin, upperCap)
            val subCount = ((partSize + ceiling - 1L) / ceiling)
                .toInt()
                .coerceIn(2, config.maxSubPartsPerSplit.coerceAtLeast(2))
            val evenSize = (partSize + subCount - 1L) / subCount
            return evenSize.takeIf { it < partSize }
        }

        /** 按包根目录细化 head 发布临界区锁，避免长耗时对象上传阻塞其他包或维护操作。 */
        internal fun lockFor(baseDir: String): Any = rootLocks.computeIfAbsent(baseDir.trimEnd('/')) { Any() }

        /** Read-only weekly audit. Resolve only direct package/user children under the selected root. */
        fun verifyAllPackages(store: SnapshotRemoteStore, remote: String, checkActive: () -> Unit = {}): Long {
            val packages = "${remote.trimEnd('/')}/${FileSnapshotChainUtil.DATA_ROOT_DIR}/packages"
            fun children(path: String): List<String> {
                checkActive()
                val entries = store.listEntriesStrict(path)
                if (entries.isNullOrEmpty() || entries.any { !it.isDirectory }) {
                    throw SnapshotStoreException("Missing or invalid snapshot directories: $path")
                }
                return entries.map { it.name }
            }
            var total = 0L
            for (pkg in children(packages)) {
                FileSnapshotChainUtil.packagesRoot(remote, pkg, 0) // validate before constructing a request
                for (name in children("$packages/$pkg")) {
                    val user = name.toIntOrNull() ?: throw SnapshotStoreException("Invalid user: $name")
                    require(user.toString() == name)
                    val dir = FileSnapshotChainUtil.packagesRoot(remote, pkg, user)
                    checkActive()
                    total += SnapshotCommitCoordinator(store, dir).verifyHistory(checkActive)
                }
            }
            return total
        }

        /** 按顺序拼接分卷并流式计算 MD5（等价于完整归档的 MD5，不生成合并文件）。 */
        fun combinedMd5(files: List<File>): String {
            val digest = MessageDigest.getInstance("MD5")
            val buffer = ByteArray(64 * 1024)
            files.forEach { file ->
                FileInputStream(file).use { input ->
                    while (true) {
                        if (Thread.currentThread().isInterrupted) {
                            throw InterruptedIOException("MD5 calculation interrupted")
                        }
                        val read = input.read(buffer)
                        if (read < 0) break
                        if (read == 0) continue
                        digest.update(buffer, 0, read)
                    }
                }
            }
            return hex(digest.digest())
        }

        private fun hex(bytes: ByteArray): String {
            val out = StringBuilder(bytes.size * 2)
            val digits = "0123456789abcdef"
            bytes.forEach { b ->
                out.append(digits[(b.toInt() shr 4) and 0xF])
                out.append(digits[b.toInt() and 0xF])
            }
            return out.toString()
        }
    }
}

/**
 * 引用计数 GC：只有未被任何快照清单引用的对象目录才会被删除。
 * 任一清单缺失/损坏、head 指向不存在清单、对象目录出现异常条目时都会中止 GC，绝不猜测性删除。
 */
class SnapshotGarbageCollector(
    private val store: SnapshotRemoteStore,
    private val baseDir: String,
) {
    data class Result(
        val deletedObjectIds: List<String>,
        val keptObjectIds: List<String>,
        val referencedObjectIds: Set<String>,
    )

    private fun join(vararg parts: String): String {
        val head = baseDir.trimEnd('/')
        val tail = parts.joinToString("/") { it.trim('/') }
        return if (head.isEmpty()) tail else "$head/$tail"
    }

    private fun snapshotsDir(): String = join(FileSnapshotChainUtil.SNAPSHOTS_DIR)
    private fun objectsDir(): String = join(FileSnapshotChainUtil.OBJECTS_DIR)
    private fun headPath(): String = join(FileSnapshotChainUtil.headRelativePath())

    fun collect(): Result = synchronized(SnapshotCommitCoordinator.SNAPSHOT_STORE_LOCK) {
        val headText = store.readTextStrict(headPath())
            ?: throw SnapshotStoreException("Missing head, abort GC with zero deletion: ${headPath()}")
        val head = FileSnapshotChainUtil.parseHead(headText)
            ?: throw SnapshotStoreException("Corrupt head, abort GC")
        if (head.representations.isNotEmpty()) {
            throw SnapshotStoreException("Legacy GC cannot collect logical snapshots; abort zero deletion")
        }
        if (head.snapshots.isEmpty()) {
            throw SnapshotStoreException("Empty head snapshots, abort GC with zero deletion: ${headPath()}")
        }
        val representationsEntries = store.listEntriesStrict(join("representations"))
        if (!representationsEntries.isNullOrEmpty()) {
            throw SnapshotStoreException("Legacy GC cannot collect repository with representations; abort zero deletion")
        }

        val manifests = mutableListOf<FileSnapshotChainUtil.SnapshotManifest>()
        val snapshotEntries = store.listEntriesStrict(snapshotsDir())
        if (snapshotEntries.isNullOrEmpty()) {
            throw SnapshotStoreException("Missing or empty snapshots dir, abort GC with zero deletion: ${snapshotsDir()}")
        }
        snapshotEntries.forEach { entry ->
            if (entry.isDirectory || !entry.name.endsWith(".json")) {
                throw SnapshotStoreException("Unexpected entry in snapshots dir: ${entry.name}")
            }
            val id = entry.name.removeSuffix(".json")
            val path = "${snapshotsDir()}/${entry.name}"
            val input = store.openInputStreamStrict(path)
                ?: throw SnapshotStoreException("Snapshot manifest vanished: $path")
            val manifest = ManifestCompression.openDecodedReader(input).buffered().use(FileSnapshotChainUtil::readManifest)
                ?: throw SnapshotStoreException("Corrupt snapshot manifest, abort GC: $path")
            if (manifest.snapshotId != id) throw SnapshotStoreException("Snapshot manifest id mismatch: $path")
            manifests += manifest
        }

        val known = manifests.map { it.snapshotId }.toSet()
        head.snapshots.forEach { (type, id) ->
            if (id !in known) throw SnapshotStoreException("Head references missing manifest for $type -> $id, abort GC")
        }

        val objectEntries = store.listEntriesStrict(objectsDir())
        val allObjectIds = objectEntries?.map { entry ->
            if (!entry.isDirectory) throw SnapshotStoreException("Unexpected file in objects dir: ${entry.name}")
            entry.name
        }.orEmpty()

        val referenced = FileSnapshotChainUtil.referencedObjectIds(manifests)
        val unreferenced = FileSnapshotChainUtil.unreferencedObjects(allObjectIds, manifests).sorted()
        unreferenced.forEach { id ->
            store.deleteDirRecursivelyStrict(join(FileSnapshotChainUtil.objectRelativePath(id)))
        }
        Result(
            deletedObjectIds = unreferenced,
            keptObjectIds = (allObjectIds.toSet() - unreferenced.toSet()).sorted(),
            referencedObjectIds = referenced,
        )
    }
}
