package com.xayah.core.util

import com.google.gson.GsonBuilder
import java.io.File
import java.io.IOException
import java.io.InterruptedIOException
import java.io.OutputStream
import java.security.DigestOutputStream
import java.security.MessageDigest
import java.util.Locale
import java.util.UUID

/**
 * 远端 head 已相对于本地 checkpoint 的 expectedHeadId 发生变化时抛出，
 * 提示调用方作废并清理旧断点，切回全新扫描打包，绝不覆盖新链。
 */
class CheckpointHeadMismatchException(message: String) : SnapshotStoreException(message)

/**
 * 跨次断点续传的本地持久化 Checkpoint 管理器（R2，100% 后端无关）。
 *
 * 存储策略：
 * - 落在应用私有 `filesDir/snapshot_upload_checkpoints/<slotKey>/` 而非 `cacheDir`，
 *   避免几十 GB 本地暂存分卷在高存储压力下被 Android 系统静默回收，也不受云端 Service `clear()` 影响。
 * - 每个 `(cloudName, remotePath, packageName, userId, dataType)` 槽位至多保留 1 份 checkpoint。
 * - 默认超期（7 天）自动清理；支持显式放弃清理与磁盘余量检查。
 */
class SnapshotCheckpointStore(
    val rootDir: File,
    private val ttlMs: Long = DEFAULT_TTL_MS,
    private val lowSpaceMarginBytes: Long = DEFAULT_LOW_SPACE_MARGIN_BYTES,
    private val clockMs: () -> Long = System::currentTimeMillis,
) {
    data class Record(
        val schemaVersion: Int = SCHEMA_VERSION,
        val checkpointId: String = UUID.randomUUID().toString(),
        val cloudName: String,
        val remotePath: String,
        val packageName: String,
        val userId: Int,
        val dataType: String,
        val mode: String, // MODE_V1 or MODE_V2
        val createdAt: Long,
        val updatedAt: Long,
        val expiresAt: Long,
        val snapshotId: String,
        val representationId: String? = null,
        val expectedHeadId: String? = null,
        val expectedRepresentationId: String? = null,
        val compressionType: String,
        val sourceDataBytes: Long,
        val displayBytes: Long,
        val `object`: FileSnapshotChainUtil.SnapshotObject,
        val md5Text: String,
        val manifestSpoolName: String = MANIFEST_SPOOL_NAME,
        val manifestSha256: String,
        val manifestSize: Long,
        val manifestChecksumText: String? = null,
        val catalogSpoolName: String? = null,
        val catalogRef: PackageLogicalSnapshot.CatalogRef? = null,
        val uploadedParts: Set<String> = emptySet(),
        val md5Uploaded: Boolean = false,
        val lastError: String? = null,
        val originStallAbsOffsets: Map<String, Long>? = null,
        val proactivelyResplitOrigins: Set<String>? = null,
    )

    data class Loaded(
        val slotKey: String,
        val slotDir: File,
        val stagingDir: File,
        val manifestFile: File,
        val catalogFile: File?,
        val record: Record,
    )

    data class Summary(
        val slotKey: String,
        val cloudName: String,
        val remotePath: String,
        val packageName: String,
        val userId: Int,
        val dataType: String,
        val mode: String,
        val snapshotId: String,
        val objectId: String,
        val createdAt: Long,
        val updatedAt: Long,
        val uploadedPartsCount: Int,
        val totalPartsCount: Int,
        val totalObjectBytes: Long,
        val localDiskBytes: Long,
        val lastError: String?,
    )

    data class ValidationResult(
        val valid: Boolean,
        val reason: String? = null,
    )

    data class DiskSpaceStatus(
        val usableBytes: Long,
        val neededBytes: Long,
        val lowSpace: Boolean,
    )

    data class ResplitResult(
        val updatedRecord: Record,
        val updatedObject: FileSnapshotChainUtil.SnapshotObject,
        val subParts: List<FileSnapshotChainUtil.ObjectPart>,
        val subPartFiles: Map<String, File>,
        val allPartFiles: Map<String, File>,
        val manifestFile: File,
    )

    private val gson = GsonBuilder().disableHtmlEscaping().create()

    fun slotKey(
        cloudName: String,
        remotePath: String,
        packageName: String,
        userId: Int,
        dataType: String,
    ): String {
        val raw = listOf(
            cloudName.trim(),
            remotePath.trim().trim('/'),
            packageName.trim(),
            userId.toString(),
            dataType.trim(),
        ).joinToString("\u0000")
        return sha256Hex(raw.toByteArray(Charsets.UTF_8)).take(24)
    }

    fun slotDir(slotKey: String): File = File(rootDir, slotKey)

    fun stagingDir(slotKey: String): File = File(slotDir(slotKey), STAGING_DIR_NAME)

    fun metadataFile(slotKey: String): File = File(slotDir(slotKey), METADATA_FILE_NAME)

    /** 准备（清空并重建）指定槽位的目录与 staging 目录；确保同包同类型最多保留 1 份断点。 */
    fun prepareFreshSlot(
        slotKey: String,
        rootDeleteFallback: ((String) -> Boolean)? = null,
    ): File {
        val dir = slotDir(slotKey)
        if (dir.exists()) {
            deleteSlot(slotKey, rootDeleteFallback)
        }
        val staging = stagingDir(slotKey)
        if (!staging.mkdirs()) {
            throw IOException("Cannot create checkpoint staging directory: ${staging.path}")
        }
        return staging
    }

    /** 检查目标存储分区的可用空间，供保留大体积本地分卷前预警与记录。 */
    fun checkDiskSpace(neededBytes: Long): DiskSpaceStatus {
        if (!rootDir.exists()) rootDir.mkdirs()
        val probeDir = if (rootDir.exists()) rootDir else (rootDir.parentFile ?: rootDir)
        val usable = runCatching { probeDir.usableSpace }.getOrDefault(0L)
        val threshold = neededBytes.coerceAtLeast(0L) + lowSpaceMarginBytes
        return DiskSpaceStatus(
            usableBytes = usable,
            neededBytes = neededBytes,
            lowSpace = usable in 1L until threshold,
        )
    }

    /** 流式写出 spool 文件并单遍计算字节数与 SHA-256。 */
    fun writeSpoolAndHash(target: File, producer: (OutputStream) -> Unit): Pair<Long, String> {
        target.parentFile?.mkdirs()
        val tmp = File(target.parentFile, "${target.name}.tmp")
        val digest = MessageDigest.getInstance("SHA-256")
        var bytes = 0L
        try {
            tmp.outputStream().buffered(64 * 1024).use { rawOut ->
                val counting = object : OutputStream() {
                    override fun write(b: Int) {
                        if (Thread.currentThread().isInterrupted) {
                            throw InterruptedIOException("Spool write interrupted: ${target.name}")
                        }
                        rawOut.write(b)
                        bytes++
                    }

                    override fun write(b: ByteArray, off: Int, len: Int) {
                        if (Thread.currentThread().isInterrupted) {
                            throw InterruptedIOException("Spool write interrupted: ${target.name}")
                        }
                        rawOut.write(b, off, len)
                        bytes += len
                    }

                    override fun flush() = rawOut.flush()
                    override fun close() = rawOut.close()
                }
                DigestOutputStream(counting, digest).use(producer)
            }
            atomicReplace(tmp, target)
            return bytes to hex(digest.digest())
        } catch (t: Throwable) {
            runCatching { tmp.delete() }
            throw t
        }
    }

    fun save(slotKey: String, record: Record) {
        val dir = slotDir(slotKey)
        if (!dir.exists() && !dir.mkdirs()) {
            throw IOException("Cannot create checkpoint slot dir: ${dir.path}")
        }
        val target = metadataFile(slotKey)
        val tmp = File(dir, "$METADATA_FILE_NAME.tmp")
        val json = gson.toJson(record)
        tmp.writeText(json, Charsets.UTF_8)
        atomicReplace(tmp, target)
    }

    fun load(
        cloudName: String,
        remotePath: String,
        packageName: String,
        userId: Int,
        dataType: String,
    ): Loaded? = loadBySlotKey(slotKey(cloudName, remotePath, packageName, userId, dataType))

    fun loadBySlotKey(slotKey: String): Loaded? = loadBySlotKeyInternal(slotKey, allowExpired = false)

    private fun loadBySlotKeyInternal(slotKey: String, allowExpired: Boolean): Loaded? {
        val dir = slotDir(slotKey)
        val meta = metadataFile(slotKey)
        if (!meta.isFile) return null
        val record = runCatching {
            gson.fromJson(meta.readText(Charsets.UTF_8), Record::class.java)
        }.getOrNull() ?: return null
        if (!isValidRecord(record)) return null
        if (!allowExpired && record.expiresAt > 0L && clockMs() > record.expiresAt) return null
        val effectiveManifestSpoolName = (record.manifestSpoolName as String?)
            ?.takeIf { it.isNotBlank() }
            ?: MANIFEST_SPOOL_NAME
        val normalizedRecord = if ((record.manifestSpoolName as Any?) == null || record.manifestSpoolName.isBlank()) {
            record.copy(manifestSpoolName = effectiveManifestSpoolName)
        } else {
            record
        }
        val staging = stagingDir(slotKey)
        val manifestFile = File(dir, effectiveManifestSpoolName)
        val catalogFile = normalizedRecord.catalogSpoolName?.takeIf { it.isNotBlank() }?.let { File(dir, it) }
        return Loaded(
            slotKey = slotKey,
            slotDir = dir,
            stagingDir = staging,
            manifestFile = manifestFile,
            catalogFile = catalogFile,
            record = normalizedRecord,
        )
    }

    private fun isSafeLocalFileName(name: String): Boolean =
        name.isNotBlank() && name != "." && name != ".." && '/' !in name && '\\' !in name

    /**
     * Gson 反序列化会绕过 Kotlin 非空类型检查，损坏或截断的合法 JSON（如 `{"schemaVersion":1}`）
     * 可能产生非空字段为 null 的 Record。显式校验关键必填字段，避免后续 NPE 永久阻塞该槽位。
     */
    private fun isValidRecord(record: Record?): Boolean {
        if (record == null || record.schemaVersion != SCHEMA_VERSION) return false
        if ((record.checkpointId as Any?) == null || record.checkpointId.isBlank()) return false
        if ((record.cloudName as Any?) == null) return false
        if ((record.remotePath as Any?) == null) return false
        if ((record.packageName as Any?) == null || record.packageName.isBlank()) return false
        if ((record.dataType as Any?) == null || record.dataType.isBlank()) return false
        if (record.mode != MODE_V1 && record.mode != MODE_V2) return false
        if ((record.snapshotId as Any?) == null || record.snapshotId.isBlank()) return false
        if ((record.compressionType as Any?) == null || record.compressionType.isBlank()) return false
        if ((record.md5Text as Any?) == null) return false
        val rawManifestSpool = record.manifestSpoolName as String?
        if (rawManifestSpool != null && rawManifestSpool.isNotBlank() && !isSafeLocalFileName(rawManifestSpool)) {
            return false
        }
        if ((record.manifestSha256 as Any?) == null || record.manifestSha256.isBlank()) return false
        val rawCatalogSpool = record.catalogSpoolName
        if (rawCatalogSpool != null && rawCatalogSpool.isNotBlank() && !isSafeLocalFileName(rawCatalogSpool)) {
            return false
        }
        val cat = record.catalogRef
        if (cat != null) {
            if ((cat.objectId as Any?) == null || cat.objectId.isBlank()) return false
            if ((cat.path as Any?) == null || cat.path.isBlank()) return false
            if ((cat.sha256 as Any?) == null || cat.sha256.isBlank()) return false
        }
        if ((record.uploadedParts as Any?) == null) return false
        if (record.uploadedParts.any { (it as Any?) == null || it.isBlank() }) return false
        val stallOffsets = record.originStallAbsOffsets
        if (stallOffsets != null && (stallOffsets as Map<*, *>).entries.any { entry ->
                val k = entry.key
                val v = entry.value
                k !is String || k.isBlank() || v !is Number || v.toLong() < 0L
            }
        ) {
            return false
        }
        val proactiveOrigins = record.proactivelyResplitOrigins
        if (proactiveOrigins != null && (proactiveOrigins as Collection<*>).any { it !is String || it.isBlank() }) {
            return false
        }
        if (record.mode == MODE_V2) {
            val repId = record.representationId
            if (repId.isNullOrBlank() ||
                record.manifestChecksumText.isNullOrBlank() ||
                record.expectedHeadId.isNullOrBlank() ||
                record.expectedRepresentationId.isNullOrBlank() ||
                record.manifestChecksumText != PackageLogicalSnapshotStore.checksumText(
                    record.manifestSha256.lowercase(Locale.US),
                    repId,
                )
            ) {
                return false
            }
        }
        val obj = record.`object`
        if ((obj as Any?) == null) return false
        if ((obj.objectId as Any?) == null || obj.objectId.isBlank()) return false
        if ((obj.archiveName as Any?) == null || obj.archiveName.isBlank()) return false
        if ((obj.md5 as Any?) == null || obj.md5.isBlank()) return false
        if ((obj.parts as Any?) == null || obj.parts.isEmpty()) return false
        if (obj.totalSize <= 0L || record.manifestSize <= 0L) return false
        val seenNames = HashSet<String>(obj.parts.size)
        var sumParts = 0L
        for (part in obj.parts) {
            if ((part as Any?) == null ||
                (part.name as Any?) == null ||
                !isSafeLocalFileName(part.name) ||
                part.size <= 0L ||
                !seenNames.add(part.name)
            ) {
                return false
            }
            sumParts = try {
                Math.addExact(sumParts, part.size)
            } catch (_: ArithmeticException) {
                return false
            }
        }
        if (sumParts != obj.totalSize) return false
        return true
    }

    /**
     * 校验本地分卷文件、md5 sidecar、压缩/序列化 manifest 与 v2 catalog 的存在性、大小与哈希。
     *
     * @param verifyPartMd5 是否在此阶段全量流式读取并核对分卷拼接 MD5（默认 true）。
     *   当紧随其后的 `commitFromCheckpoint` / `commitAdvanceFromCheckpoint` 会强制执行一次全量 MD5 校验时，
     *   调用方可传 `false` 先做 O(1) 结构与 manifest SHA-256 预检，避免 50+ GiB 断点被重复哈希两遍。
     */
    fun validateLocalArtifacts(loaded: Loaded, verifyPartMd5: Boolean = true): ValidationResult {
        val rec = loaded.record
        if (rec.expiresAt > 0L && clockMs() > rec.expiresAt) {
            return ValidationResult(false, "Checkpoint expired")
        }
        if (!loaded.stagingDir.isDirectory) {
            return ValidationResult(false, "Staging directory missing: ${loaded.stagingDir.path}")
        }
        if (rec.`object`.parts.isEmpty()) {
            return ValidationResult(false, "Checkpoint object has no parts")
        }
        val orderedPartFiles = ArrayList<File>(rec.`object`.parts.size)
        for (part in rec.`object`.parts) {
            val file = File(loaded.stagingDir, part.name)
            if (!file.isFile) {
                return ValidationResult(false, "Missing local part file: ${part.name}")
            }
            if (file.length() != part.size) {
                return ValidationResult(false, "Local part size mismatch: ${part.name} actual=${file.length()} expected=${part.size}")
            }
            orderedPartFiles += file
        }
        val sidecarMd5 = FileSnapshotChainUtil.md5Token(rec.md5Text)
        if (sidecarMd5 == null || !sidecarMd5.equals(rec.`object`.md5, ignoreCase = true)) {
            return ValidationResult(
                false,
                "Local md5 sidecar mismatch: sidecar=$sidecarMd5 expected=${rec.`object`.md5}",
            )
        }
        if (!loaded.manifestFile.isFile) {
            return ValidationResult(false, "Missing manifest spool: ${loaded.manifestFile.name}")
        }
        if (loaded.manifestFile.length() != rec.manifestSize) {
            return ValidationResult(false, "Manifest spool size mismatch: actual=${loaded.manifestFile.length()} expected=${rec.manifestSize}")
        }
        val actualManifestHash = try {
            sha256File(loaded.manifestFile)
        } catch (e: InterruptedIOException) {
            throw e
        } catch (_: IOException) {
            null
        }
        if (actualManifestHash == null || !actualManifestHash.equals(rec.manifestSha256, ignoreCase = true)) {
            return ValidationResult(false, "Manifest spool SHA-256 mismatch")
        }
        if (rec.mode == MODE_V2) {
            val catRef = rec.catalogRef
            if (catRef != null) {
                val catFile = loaded.catalogFile
                if (catFile == null || !catFile.isFile) {
                    return ValidationResult(false, "Missing v2 catalog spool")
                }
                if (catFile.length() != catRef.size) {
                    return ValidationResult(false, "v2 catalog spool size mismatch")
                }
                val actualCatHash = try {
                    sha256File(catFile)
                } catch (e: InterruptedIOException) {
                    throw e
                } catch (_: IOException) {
                    null
                }
                if (actualCatHash == null || !actualCatHash.equals(catRef.sha256, ignoreCase = true)) {
                    return ValidationResult(false, "v2 catalog spool SHA-256 mismatch")
                }
            }
            val repId = rec.representationId
            if (repId.isNullOrBlank() ||
                rec.manifestChecksumText.isNullOrBlank() ||
                rec.expectedHeadId.isNullOrBlank() ||
                rec.expectedRepresentationId.isNullOrBlank()
            ) {
                return ValidationResult(false, "Missing v2 representation metadata")
            }
            if (rec.manifestChecksumText != PackageLogicalSnapshotStore.checksumText(
                    actualManifestHash.lowercase(Locale.US),
                    repId,
                )
            ) {
                return ValidationResult(false, "v2 representation checksumText mismatch")
            }
        }
        if (verifyPartMd5) {
            val actualObjectMd5 = try {
                SnapshotCommitCoordinator.combinedMd5(orderedPartFiles)
            } catch (e: InterruptedIOException) {
                throw e
            } catch (e: IOException) {
                return ValidationResult(false, "Local object MD5 mismatch: failed to read local parts (${e.message})")
            }
            if (!actualObjectMd5.equals(rec.`object`.md5, ignoreCase = true)) {
                return ValidationResult(
                    false,
                    "Local object MD5 mismatch: actual=$actualObjectMd5 expected=${rec.`object`.md5}",
                )
            }
        }
        return ValidationResult(true)
    }

    fun partFilesMap(loaded: Loaded): Map<String, File> =
        loaded.record.`object`.parts.associate { part -> part.name to File(loaded.stagingDir, part.name) }

    private fun refreshedExpiresAt(existingExpiresAt: Long, nowMs: Long): Long =
        if (existingExpiresAt > 0L) maxOf(existingExpiresAt, nowMs + ttlMs) else 0L

    fun markPartUploaded(slotKey: String, partName: String) {
        val loaded = loadBySlotKeyInternal(slotKey, allowExpired = true) ?: return
        val now = clockMs()
        val updated = loaded.record.copy(
            uploadedParts = loaded.record.uploadedParts + partName,
            updatedAt = now,
            expiresAt = refreshedExpiresAt(loaded.record.expiresAt, now),
        )
        save(slotKey, updated)
    }

    fun markPartUnconfirmed(slotKey: String, partName: String) {
        val loaded = loadBySlotKeyInternal(slotKey, allowExpired = true) ?: return
        if (partName !in loaded.record.uploadedParts) return
        val now = clockMs()
        val updated = loaded.record.copy(
            uploadedParts = loaded.record.uploadedParts - partName,
            updatedAt = now,
            expiresAt = refreshedExpiresAt(loaded.record.expiresAt, now),
        )
        save(slotKey, updated)
    }

    fun markMd5Uploaded(slotKey: String) {
        val loaded = loadBySlotKeyInternal(slotKey, allowExpired = true) ?: return
        val now = clockMs()
        val updated = loaded.record.copy(
            md5Uploaded = true,
            updatedAt = now,
            expiresAt = refreshedExpiresAt(loaded.record.expiresAt, now),
        )
        save(slotKey, updated)
    }

    fun refreshExpiry(slotKey: String) {
        val loaded = loadBySlotKeyInternal(slotKey, allowExpired = true) ?: return
        val now = clockMs()
        val updated = loaded.record.copy(
            updatedAt = now,
            expiresAt = refreshedExpiresAt(loaded.record.expiresAt, now),
        )
        save(slotKey, updated)
    }

    fun recordFailure(slotKey: String, errorMessage: String?) {
        val loaded = loadBySlotKeyInternal(slotKey, allowExpired = true) ?: return
        val updated = loaded.record.copy(
            lastError = errorMessage?.take(500),
            updatedAt = clockMs(),
        )
        save(slotKey, updated)
    }

    fun recordOriginStallOffset(slotKey: String, originPartName: String, absOriginOffset: Long) {
        val loaded = loadBySlotKeyInternal(slotKey, allowExpired = true) ?: return
        val now = clockMs()
        val updated = loaded.record.copy(
            originStallAbsOffsets = loaded.record.originStallAbsOffsets.orEmpty() + (originPartName to absOriginOffset),
            updatedAt = now,
            expiresAt = refreshedExpiresAt(loaded.record.expiresAt, now),
        )
        save(slotKey, updated)
    }

    fun recordProactivelyResplitOrigin(slotKey: String, originPartName: String) {
        val loaded = loadBySlotKeyInternal(slotKey, allowExpired = true) ?: return
        val existing = loaded.record.proactivelyResplitOrigins.orEmpty()
        if (originPartName in existing) return
        val now = clockMs()
        val updated = loaded.record.copy(
            proactivelyResplitOrigins = existing + originPartName,
            updatedAt = now,
            expiresAt = refreshedExpiresAt(loaded.record.expiresAt, now),
        )
        save(slotKey, updated)
    }

    /**
     * 自适应单卷重切：将本地暂存中反复停滞的单个分卷 [oldPartName] 无损切成若干个不超过
     * [targetSubPartBytes] 的子卷，校验逐字节 MD5 一致后流式重写 `manifest.spool`（O(1) 内存）
     * 并原子落盘 `checkpoint.json`，最后删除已被替代的原本地分卷以释放空间。
     *
     * 任一步失败时自动清理半成品子卷，保持原分卷、原 manifest 与原 checkpoint 完好无损。
     */
    fun replacePartWithSubParts(
        slotKey: String,
        oldPartName: String,
        targetSubPartBytes: Long,
        minFreeMarginBytes: Long = DEFAULT_RESPLIT_FREE_MARGIN_BYTES,
    ): ResplitResult {
        require(targetSubPartBytes > 0L) { "targetSubPartBytes must be positive: $targetSubPartBytes" }
        val loaded = loadBySlotKeyInternal(slotKey, allowExpired = true)
            ?: throw IOException("Checkpoint missing for adaptive re-split: slot=$slotKey")
        val rec = loaded.record
        val obj = rec.`object`
        val partIndex = obj.parts.indexOfFirst { it.name == oldPartName }
        require(partIndex >= 0) { "Part $oldPartName not found in checkpoint object ${obj.objectId}" }
        require(oldPartName !in rec.uploadedParts) { "Refusing to re-split already uploaded part $oldPartName" }
        val oldPart = obj.parts[partIndex]
        val oldFile = File(loaded.stagingDir, oldPart.name)
        if (!oldFile.isFile || oldFile.length() != oldPart.size) {
            throw IOException("Local part missing or size mismatch for re-split: ${oldFile.path} expected=${oldPart.size}")
        }
        val sidecarMd5 = FileSnapshotChainUtil.md5Token(rec.md5Text)
        if (sidecarMd5 == null || !sidecarMd5.equals(obj.md5, ignoreCase = true)) {
            throw IOException("Checkpoint md5 sidecar mismatch for adaptive re-split: ${obj.objectId}")
        }
        require(oldPart.size > targetSubPartBytes) {
            "Part $oldPartName size=${oldPart.size} is already <= targetSubPartBytes=$targetSubPartBytes"
        }

        val usable = runCatching { loaded.stagingDir.usableSpace }.getOrDefault(0L)
        val manifestBytes = if (loaded.manifestFile.isFile) loaded.manifestFile.length() else 0L
        val needed = oldPart.size + manifestBytes + minFreeMarginBytes.coerceAtLeast(0L)
        if (usable in 1L until needed) {
            throw IOException(
                "Insufficient local storage to adaptively re-split $oldPartName: " +
                    "usable=$usable needed=$needed dir=${loaded.stagingDir.path}"
            )
        }

        val subCount = ((oldPart.size + targetSubPartBytes - 1L) / targetSubPartBytes).toInt()
        require(subCount in 2..99) { "Adaptive re-split requires 2..99 sub-parts, got $subCount" }
        val evenChunkSize = (oldPart.size + subCount - 1L) / subCount
        val existingNames = obj.parts.mapTo(HashSet()) { it.name }
        val namePrefix = if (oldPart.name == obj.archiveName) {
            "${obj.archiveName}${FileSnapshotChainUtil.PART_INFIX}s"
        } else {
            "${oldPart.name}.s"
        }

        val createdFiles = mutableListOf<File>()
        val subParts = mutableListOf<FileSnapshotChainUtil.ObjectPart>()
        val subPartFiles = LinkedHashMap<String, File>(subCount)
        var newManifestFile: File? = null
        var committed = false
        try {
            val origDigest = MessageDigest.getInstance("MD5")
            val buffer = ByteArray(256 * 1024)
            var remainingTotal = oldPart.size
            oldFile.inputStream().use { input ->
                for (i in 0 until subCount) {
                    if (remainingTotal <= 0L) break
                    val plannedSize = minOf(evenChunkSize, remainingTotal)
                    val subName = String.format(Locale.US, "%s%02d", namePrefix, i)
                    require(subName !in existingNames) { "Adaptive sub-part name collision: $subName" }
                    val subFile = File(loaded.stagingDir, subName)
                    if (subFile.exists() && !subFile.delete()) {
                        throw IOException("Cannot overwrite stale sub-part file: ${subFile.path}")
                    }
                    createdFiles += subFile
                    var writtenForSub = 0L
                    subFile.outputStream().buffered(256 * 1024).use { out ->
                        while (writtenForSub < plannedSize) {
                            if (Thread.currentThread().isInterrupted) {
                                throw InterruptedIOException("Adaptive re-split interrupted while splitting ${oldFile.name}")
                            }
                            val toRead = minOf(buffer.size.toLong(), plannedSize - writtenForSub).toInt()
                            val n = input.read(buffer, 0, toRead)
                            if (n < 0) throw IOException("Unexpected EOF while splitting ${oldFile.path}")
                            if (n == 0) continue
                            origDigest.update(buffer, 0, n)
                            out.write(buffer, 0, n)
                            writtenForSub += n
                        }
                        out.flush()
                    }
                    if (subFile.length() != plannedSize) {
                        throw IOException("Sub-part length mismatch: ${subFile.path} actual=${subFile.length()} expected=$plannedSize")
                    }
                    subParts += FileSnapshotChainUtil.ObjectPart(name = subName, size = writtenForSub)
                    subPartFiles[subName] = subFile
                    remainingTotal -= writtenForSub
                }
                if (remainingTotal != 0L || input.read() != -1) {
                    throw IOException("Adaptive split byte count mismatch for ${oldFile.path}")
                }
            }
            val origMd5 = hex(origDigest.digest())
            val splitMd5 = SnapshotCommitCoordinator.combinedMd5(createdFiles)
            if (!origMd5.equals(splitMd5, ignoreCase = true)) {
                throw IOException("Adaptive re-split MD5 verification failed for ${oldFile.path}: orig=$origMd5 split=$splitMd5")
            }
            if (obj.parts.size == 1 && !splitMd5.equals(obj.md5, ignoreCase = true)) {
                throw IOException("Adaptive re-split object MD5 mismatch for ${oldFile.path}: split=$splitMd5 expected=${obj.md5}")
            }

            val updatedParts = buildList(obj.parts.size - 1 + subParts.size) {
                addAll(obj.parts.subList(0, partIndex))
                addAll(subParts)
                addAll(obj.parts.subList(partIndex + 1, obj.parts.size))
            }
            if (updatedParts.sumOf { it.size } != obj.totalSize) {
                throw IOException("Adaptive re-split total size mismatch for ${obj.objectId}")
            }
            val updatedObject = obj.copy(parts = updatedParts)

            // O(1) 内存流式写入独立代次 manifest.<gen>.spool（绝不覆盖原 manifest.spool），
            // 确保若随后的 save(checkpoint.json) 失败或进程中止，旧 checkpoint 与旧 manifest 100% 一致。
            val newManifestSpoolName = "manifest.${UUID.randomUUID().toString().replace("-", "").take(12)}.spool"
            val targetManifestFile = File(loaded.slotDir, newManifestSpoolName)
            newManifestFile = targetManifestFile
            val (newManifestSize, newManifestSha256, newChecksumText) = rewriteManifestSpoolForObject(
                loaded = loaded,
                updatedObject = updatedObject,
                targetManifestFile = targetManifestFile,
            )

            val now = clockMs()
            val updatedRecord = rec.copy(
                `object` = updatedObject,
                manifestSpoolName = newManifestSpoolName,
                manifestSize = newManifestSize,
                manifestSha256 = newManifestSha256,
                manifestChecksumText = newChecksumText ?: rec.manifestChecksumText,
                uploadedParts = rec.uploadedParts - oldPartName,
                updatedAt = now,
                expiresAt = refreshedExpiresAt(rec.expiresAt, now),
            )
            save(slotKey, updatedRecord)
            committed = true

            // 仅在新代次 manifest 与 checkpoint.json 均已原子提交后，删除已被替代的原分卷与旧 manifest spool
            runCatching { oldFile.delete() }
            if (loaded.manifestFile.name != newManifestSpoolName) {
                runCatching { loaded.manifestFile.delete() }
            }

            val allPartFiles = updatedObject.parts.associate { part ->
                part.name to File(loaded.stagingDir, part.name)
            }
            return ResplitResult(
                updatedRecord = updatedRecord,
                updatedObject = updatedObject,
                subParts = subParts,
                subPartFiles = subPartFiles,
                allPartFiles = allPartFiles,
                manifestFile = targetManifestFile,
            )
        } catch (t: Throwable) {
            if (!committed) {
                createdFiles.forEach { file -> runCatching { file.delete() } }
                newManifestFile?.let { file -> runCatching { file.delete() } }
            }
            throw t
        }
    }

    private fun rewriteManifestSpoolForObject(
        loaded: Loaded,
        updatedObject: FileSnapshotChainUtil.SnapshotObject,
        targetManifestFile: File,
    ): Triple<Long, String, String?> {
        val rec = loaded.record
        val manifestFile = loaded.manifestFile
        if (!manifestFile.isFile) {
            throw IOException("Missing manifest spool for adaptive re-split: ${manifestFile.path}")
        }
        val rewriteTmp = File(targetManifestFile.parentFile, "${targetManifestFile.name}.resplit.tmp")
        try {
            val (newSize, newSha256) = writeSpoolAndHash(rewriteTmp) { out ->
                if (rec.mode == MODE_V2) {
                    manifestFile.inputStream().buffered(64 * 1024).reader(Charsets.UTF_8).use { reader ->
                        out.writer(Charsets.UTF_8).buffered(64 * 1024).use { writer ->
                            val replaced = PackageLogicalSnapshot.rewriteManifestObjectStreaming(
                                reader = reader,
                                writer = writer,
                                updated = updatedObject,
                            )
                            if (!replaced) {
                                throw IOException("Target object ${updatedObject.objectId} not found in v2 manifest spool")
                            }
                        }
                    }
                } else {
                    manifestFile.inputStream().buffered(64 * 1024).use { rawIn ->
                        ManifestCompression.openDecodedReader(rawIn).buffered(64 * 1024).use { reader ->
                            ManifestCompression.writeCompressedUtf8(out) { writer ->
                                val replaced = FileSnapshotChainUtil.rewriteManifestObjectStreaming(
                                    reader = reader,
                                    writer = writer,
                                    updated = updatedObject,
                                )
                                if (!replaced) {
                                    throw IOException("Target object ${updatedObject.objectId} not found in v1 manifest spool")
                                }
                            }
                        }
                    }
                }
            }
            atomicReplace(rewriteTmp, targetManifestFile)
            val checksumText = if (rec.mode == MODE_V2) {
                val repId = requireNotNull(rec.representationId) { "Missing v2 representationId in checkpoint" }
                PackageLogicalSnapshotStore.checksumText(newSha256, repId)
            } else {
                null
            }
            return Triple(newSize, newSha256, checksumText)
        } catch (t: Throwable) {
            runCatching { rewriteTmp.delete() }
            throw t
        }
    }

    fun deleteSlot(
        slotKey: String,
        rootDeleteFallback: ((String) -> Boolean)? = null,
    ): Boolean {
        val dir = slotDir(slotKey)
        if (!dir.exists()) return true
        if (dir.deleteRecursively()) return true
        return rootDeleteFallback?.invoke(dir.path) == true || !dir.exists()
    }

    fun deleteAll(rootDeleteFallback: ((String) -> Boolean)? = null): Int {
        if (!rootDir.isDirectory) return 0
        var removed = 0
        rootDir.listFiles()?.forEach { child ->
            if (child.isDirectory) {
                if (deleteSlot(child.name, rootDeleteFallback)) removed++
            }
        }
        return removed
    }

    /** 列出已超期、损坏或超过宽限期的孤立断点槽位，供调用方按需结合 root 兜底删除。 */
    fun findExpiredSlotKeys(): List<String> {
        if (!rootDir.isDirectory) return emptyList()
        val now = clockMs()
        return rootDir.listFiles()
            ?.filter { it.isDirectory }
            ?.filter { dir ->
                val meta = File(dir, METADATA_FILE_NAME)
                if (!meta.isFile) {
                    // 未落盘 checkpoint.json 的孤立暂存目录：超过 1 小时即清理
                    (now - dir.lastModified()) > ORPHAN_STAGING_GRACE_MS
                } else {
                    val rec = runCatching {
                        gson.fromJson(meta.readText(Charsets.UTF_8), Record::class.java)
                    }.getOrNull()
                    !isValidRecord(rec) || (rec != null && rec.expiresAt > 0L && now > rec.expiresAt)
                }
            }
            ?.map { it.name }
            .orEmpty()
    }

    /** 清理已超期或损坏且超过宽限期的断点目录。 */
    fun purgeExpired(rootDeleteFallback: ((String) -> Boolean)? = null): Int {
        var purged = 0
        for (slotKey in findExpiredSlotKeys()) {
            if (deleteSlot(slotKey, rootDeleteFallback)) {
                purged++
            }
        }
        return purged
    }

    fun listAll(): List<Summary> {
        if (!rootDir.isDirectory) return emptyList()
        val now = clockMs()
        return rootDir.listFiles()
            ?.filter { it.isDirectory }
            ?.mapNotNull { dir ->
                val loaded = loadBySlotKey(dir.name) ?: return@mapNotNull null
                val rec = loaded.record
                if (rec.expiresAt > 0L && now > rec.expiresAt) return@mapNotNull null
                Summary(
                    slotKey = loaded.slotKey,
                    cloudName = rec.cloudName,
                    remotePath = rec.remotePath,
                    packageName = rec.packageName,
                    userId = rec.userId,
                    dataType = rec.dataType,
                    mode = rec.mode,
                    snapshotId = rec.snapshotId,
                    objectId = rec.`object`.objectId,
                    createdAt = rec.createdAt,
                    updatedAt = rec.updatedAt,
                    uploadedPartsCount = rec.uploadedParts.size,
                    totalPartsCount = rec.`object`.parts.size,
                    totalObjectBytes = rec.`object`.totalSize,
                    localDiskBytes = directoryBytes(dir),
                    lastError = rec.lastError,
                )
            }
            ?.sortedByDescending { it.updatedAt }
            .orEmpty()
    }

    fun listForCloud(cloudName: String, remotePath: String): List<Summary> {
        val normCloud = cloudName.trim()
        val normRemote = remotePath.trim().trim('/')
        return listAll().filter {
            it.cloudName.trim() == normCloud && it.remotePath.trim().trim('/') == normRemote
        }
    }

    fun defaultExpiresAt(createdAt: Long = clockMs()): Long = createdAt + ttlMs

    private fun atomicReplace(tmp: File, target: File) {
        if (tmp.renameTo(target)) return
        if (target.exists()) target.delete()
        if (tmp.renameTo(target)) return
        tmp.copyTo(target, overwrite = true)
        tmp.delete()
    }

    private fun directoryBytes(dir: File): Long = runCatching {
        dir.walkTopDown().filter { it.isFile }.sumOf { it.length() }
    }.getOrDefault(0L)

    companion object {
        const val CHECKPOINT_DIR_NAME = "snapshot_upload_checkpoints"
        const val STAGING_DIR_NAME = "staging"
        const val METADATA_FILE_NAME = "checkpoint.json"
        const val MANIFEST_SPOOL_NAME = "manifest.spool"
        const val CATALOG_SPOOL_NAME = "catalog.spool"
        const val SCHEMA_VERSION = 1
        const val MODE_V1 = "v1"
        const val MODE_V2 = "v2"
        const val DEFAULT_TTL_MS: Long = 7L * 24L * 3600L * 1000L // 7 days
        const val DEFAULT_LOW_SPACE_MARGIN_BYTES: Long = 1024L * 1024L * 1024L // 1 GiB
        const val DEFAULT_RESPLIT_FREE_MARGIN_BYTES: Long = 64L * 1024L * 1024L // 64 MiB
        private const val ORPHAN_STAGING_GRACE_MS: Long = 3600L * 1000L // 1 hour

        fun defaultRootDir(filesDir: File): File = File(filesDir, CHECKPOINT_DIR_NAME)

        fun sha256File(file: File): String {
            val digest = MessageDigest.getInstance("SHA-256")
            val buffer = ByteArray(64 * 1024)
            file.inputStream().use { input ->
                while (true) {
                    if (Thread.currentThread().isInterrupted) {
                        throw InterruptedIOException("Interrupted while hashing ${file.path}")
                    }
                    val n = input.read(buffer)
                    if (n < 0) break
                    if (n > 0) digest.update(buffer, 0, n)
                }
            }
            return hex(digest.digest())
        }

        private fun sha256Hex(bytes: ByteArray): String =
            hex(MessageDigest.getInstance("SHA-256").digest(bytes))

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
