package com.xayah.core.util

import java.io.File
import java.io.FilterInputStream
import java.io.IOException
import java.io.InterruptedIOException
import java.io.InputStream
import java.io.InputStreamReader
import java.nio.charset.CodingErrorAction
import java.security.DigestInputStream
import java.security.MessageDigest
import com.xayah.core.util.FileSnapshotChainUtil as Chain
import com.xayah.core.util.PackageLogicalSnapshot as Logical

/** Immutable v2 metadata publication. No method here deletes, moves or copies cloud objects. */
class PackageLogicalSnapshotStore(private val store: SnapshotRemoteStore, private val baseDir: String) {
    private val legacy = SnapshotCommitCoordinator(store, baseDir)
    private fun join(relative: String) = "${baseDir.trimEnd('/')}/$relative"
    fun representationPath(representationId: String) = join(Logical.representationRelativePath(representationId))
    fun checksumPath(representationId: String) = representationPath(representationId).removeSuffix(".json") + ".sha256"
    fun catalogPath(ref: Logical.CatalogRef): String {
        require(ref.objectId.matches(Regex("^(?!\\.{1,2}$)[A-Za-z0-9._-]{1,128}$")) &&
            ref.sha256.matches(Regex("[a-f0-9]{64}")) && ref.size > 0 &&
            ref.path == "${Logical.MEMBERS_DIR}/${ref.objectId}-${ref.sha256}.json") { "Invalid catalog reference" }
        return join(ref.path)
    }

    fun readRepresentation(representationId: String): Logical.Manifest? {
        val path = representationPath(representationId)
        val input = store.openInputStreamStrict(path) ?: return null
        val digest = MessageDigest.getInstance("SHA-256")
        val manifest = strictReader(DigestInputStream(input, digest)).use(Logical::readManifest)
            ?: throw SnapshotStoreException("Invalid logical representation: $path")
        if (manifest.representationId != representationId) throw SnapshotStoreException("Representation id mismatch: $path")
        val checksum = store.readTextStrict(checksumPath(representationId))
            ?: throw SnapshotStoreException("Missing representation checksum: $path")
        if (checksum != checksumText(hex(digest.digest()), representationId)) {
            throw SnapshotStoreException("Representation SHA-256 mismatch: $path")
        }
        return manifest
    }

    fun readCatalog(ref: Logical.CatalogRef): Logical.MemberCatalog? {
        val path = catalogPath(ref)
        val input = store.openInputStreamStrict(path) ?: return null
        val count = CountedInput(input)
        val digest = MessageDigest.getInstance("SHA-256")
        val catalog = strictReader(DigestInputStream(count, digest)).use(Logical::readCatalog)
            ?: throw SnapshotStoreException("Invalid member catalog: $path")
        if (count.bytes != ref.size || hex(digest.digest()) != ref.sha256 || Logical.catalogRef(catalog) != ref) {
            throw SnapshotStoreException("Member catalog size/hash/reference mismatch: $path")
        }
        return catalog
    }

    /** Daily backup checks existing layouts, never GETs old catalogs, sidecars or object content. */
    fun verifyBackupMetadata(manifest: Logical.Manifest) {
        Logical.validate(manifest)
        val representations = listing(join(Logical.REPRESENTATIONS_DIR))
        val jsonName = "${manifest.representationId}.json"
        val json = representations[jsonName]
        val size = Logical.serializedManifestSize(manifest)
        if (json == null || json.isDirectory || json.size != size) throw SnapshotStoreException("Representation layout mismatch: $jsonName")
        val checksum = representations["${manifest.representationId}.sha256"]
        if (checksum == null || checksum.isDirectory || checksum.size != checksumText("0".repeat(64), manifest.representationId).toByteArray(Charsets.UTF_8).size.toLong()) {
            throw SnapshotStoreException("Representation checksum layout mismatch: $jsonName")
        }
        if (manifest.catalogs.isNotEmpty()) {
            val catalogs = listing(join(Logical.MEMBERS_DIR))
            manifest.catalogs.forEach { ref ->
                val entry = catalogs[ref.path.substringAfterLast('/')]
                if (entry == null || entry.isDirectory || entry.size != ref.size) throw SnapshotStoreException("Member catalog layout mismatch: ${ref.path}")
            }
        }
        manifest.objects.forEach(legacy::verifyLayout)
    }

    /** Preserve every old representation. Publish only after all new metadata has been read back. */
    fun commitAdvance(
        build: Logical.Build, uploads: Map<String, SnapshotCommitCoordinator.UploadObject>, expectedHead: Chain.SnapshotHead,
        previous: Logical.Manifest, publishHead: Boolean = true,
        resumeGrant: SnapshotCommitCoordinator.ResumeGrant? = null,
        onProgress: (String) -> Unit = {},
    ): Chain.SnapshotHead {
        val manifest = build.manifest
        Logical.validate(manifest)
        Logical.validate(previous)
        if (!Chain.validateHead(expectedHead).ok || expectedHead.snapshots[previous.dataType] != previous.snapshotId ||
            expectedHead.representations[previous.dataType] != previous.representationId || manifest.dataType != previous.dataType ||
            manifest.archivePrefix != previous.archivePrefix || manifest.compressionType != previous.compressionType ||
            manifest.exclusionList != previous.exclusionList || manifest.snapshotId == previous.snapshotId ||
            manifest.representationId == previous.representationId) throw SnapshotStoreException("Logical advance parent/head mismatch")
        val newHead = expectedHead.copy(schemaVersion = 2,
            snapshots = expectedHead.snapshots + (manifest.dataType to manifest.snapshotId),
            representations = expectedHead.representations + (manifest.dataType to manifest.representationId))
        val oldObjects = previous.objects.associateBy { it.objectId }
        val oldRefs = previous.catalogs.associateBy { it.objectId }
        val newIds = manifest.objects.map { it.objectId }.toSet() - oldObjects.keys
        if (build.memberCatalogs.keys != newIds || uploads.keys != newIds) throw SnapshotStoreException("New object/catalog/upload set mismatch")
        if (newIds.size > 1) throw SnapshotStoreException("A daily logical advance has at most one new payload")
        val newId = newIds.singleOrNull()
        val derived = Logical.advance(previous, manifest.entries, manifest.snapshotId, manifest.representationId, manifest.createdAt,
            newId?.let { wanted -> manifest.objects.single { it.objectId == wanted } }, newId?.let { build.memberCatalogs.getValue(it) })
        if (derived != build) throw SnapshotStoreException("Logical advance provenance differs from parent/diff")
        val atStart = legacy.readHead()
        if (atStart == newHead) {
            val existing = readRepresentation(manifest.representationId)
            if (existing != manifest) throw SnapshotStoreException("Committed representation differs from retry")
            verifyBackupMetadata(manifest)
            onProgress("Reused committed logical advance ${manifest.representationId}")
            return newHead
        }
        if (atStart != expectedHead) throw SnapshotStoreException("Snapshot head changed before logical advance")
        verifyBackupMetadata(previous)
        val updatedObjects = mutableMapOf<String, Chain.SnapshotObject>()
        for (obj in manifest.objects) {
            val known = oldObjects[obj.objectId]
            if (known != null) {
                if (known != obj || manifest.catalogs.single { it.objectId == obj.objectId } != oldRefs[obj.objectId]) {
                    throw SnapshotStoreException("Changed immutable object/catalog: ${obj.objectId}")
                }
                onProgress("Reused object ${obj.objectId} bytes=${obj.totalSize}")
            } else {
                val upload = uploads.getValue(obj.objectId)
                if (upload.`object` != obj) throw SnapshotStoreException("Upload definition mismatch: ${obj.objectId}")
                val existing = store.listEntriesStrict(legacy.objectDir(obj.objectId))
                val effectiveObj = if (existing == null) {
                    val grant = resumeGrant?.takeIf { it.objectId == obj.objectId }
                    legacy.uploadObjectWithResume(obj, upload, existingEntries = null, resumeGrant = grant, onProgress = onProgress)
                } else if (resumeGrant != null && resumeGrant.objectId == obj.objectId) {
                    legacy.uploadObjectWithResume(obj, upload, existingEntries = existing, resumeGrant = resumeGrant, onProgress = onProgress)
                } else {
                    // A completed upload from this exact retry may be reused; a partial object aborts.
                    legacy.verifyLayout(obj)
                    val sidecar = store.readTextStrict("${legacy.objectDir(obj.objectId)}/${obj.archiveName}.md5")
                    if (Chain.md5Token(sidecar) != obj.md5.lowercase()) throw SnapshotStoreException("Uncommitted object sidecar mismatch: ${obj.objectId}")
                    onProgress("Reused completed upload ${obj.objectId}")
                    obj
                }
                if (effectiveObj != obj) updatedObjects[obj.objectId] = effectiveObj
                legacy.verifyLayout(effectiveObj)
            }
        }
        val effectiveManifest = if (updatedObjects.isEmpty()) {
            manifest
        } else {
            manifest.copy(objects = manifest.objects.map { updatedObjects[it.objectId] ?: it })
        }
        for (ref in effectiveManifest.catalogs.filter { it.objectId in newIds }) {
            val catalog = build.memberCatalogs.getValue(ref.objectId)
            if (Logical.catalogRef(catalog) != ref) throw SnapshotStoreException("New member catalog reference mismatch: ${ref.path}")
            val path = catalogPath(ref)
            if (!store.existsStrict(path)) store.writeNewTextStrict(path, Logical.serializeCatalog(catalog))
            if (readCatalog(ref) != catalog) throw SnapshotStoreException("New member catalog read-back mismatch: $path")
            onProgress("Verified catalog ${ref.path} bytes=${ref.size}")
        }
        // The model ensures exact source coverage. New member hashes are checked before publication.
        // Avoid materializing an 810k-entry HashMap; manifest.entries is sorted by path.
        val sortedEntries = effectiveManifest.entries
        effectiveManifest.sources.filter { it.objectId in newIds }.forEach { source ->
            val catalog = build.memberCatalogs.getValue(source.objectId)
            if (source.memberIndex !in catalog.members.indices) throw SnapshotStoreException("New source index mismatch: ${source.path}")
            val member = catalog.members[source.memberIndex]
            val idx = sortedEntries.binarySearchBy(source.path) { it.path }
            if (idx < 0) throw SnapshotStoreException("New source missing in entries: ${source.path}")
            val entry = sortedEntries[idx]
            if (member.size != entry.size || member.sha256 != entry.contentSha256) throw SnapshotStoreException("New source content mismatch: ${source.path}")
        }
        val path = representationPath(effectiveManifest.representationId)
        val digest = MessageDigest.getInstance("SHA-256")
        var manifestBytes = 0L
        if (store.existsStrict(path)) {
            val existing = store.openInputStreamStrict(path)?.use { strictReader(it).use(Logical::readManifest) }
            if (existing != effectiveManifest) throw SnapshotStoreException("Immutable representation already exists: $path")
            Logical.writeManifest(effectiveManifest, object : java.io.Writer() {
                override fun write(cbuf: CharArray, off: Int, len: Int) {
                    val bytes = String(cbuf, off, len).toByteArray(Charsets.UTF_8)
                    digest.update(bytes)
                    manifestBytes += bytes.size
                }
                override fun flush() = Unit
                override fun close() = Unit
            })
        } else {
            store.writeNewTextStreamStrict(path) { target ->
                Logical.writeManifest(effectiveManifest, object : java.io.Writer() {
                    override fun write(cbuf: CharArray, off: Int, len: Int) {
                        target.write(cbuf, off, len)
                        val bytes = String(cbuf, off, len).toByteArray(Charsets.UTF_8)
                        digest.update(bytes)
                        manifestBytes += bytes.size
                    }
                    override fun flush() = target.flush()
                    override fun close() = target.flush()
                })
            }
        }
        val manifestSha256 = digest.digest().joinToString("") { "%02x".format(it) }
        val checksum = checksumText(manifestSha256, effectiveManifest.representationId)
        val checksumPath = checksumPath(effectiveManifest.representationId)
        if (store.existsStrict(checksumPath)) {
            if (store.readTextStrict(checksumPath) != checksum) throw SnapshotStoreException("Immutable checksum already differs: $checksumPath")
        } else store.writeNewTextStrict(checksumPath, checksum)
        if (readRepresentation(effectiveManifest.representationId) != effectiveManifest) throw SnapshotStoreException("Representation read-back mismatch: $path")
        verifyBackupMetadata(effectiveManifest)
        onProgress("Verified representation ${effectiveManifest.representationId} bytes=$manifestBytes")
        return synchronized(SnapshotCommitCoordinator.lockFor(baseDir)) {
            if (legacy.readHead() != expectedHead) throw SnapshotStoreException("Snapshot head changed before publication")
            if (!publishHead) {
                onProgress("Staged logical snapshot ${effectiveManifest.snapshotId} representation=${effectiveManifest.representationId} for batch head publication")
                return@synchronized newHead
            }
            try {
                store.replaceTextIfMatchStrict(
                    legacy.headPath(),
                    expectedHead?.let(Chain::serializeHead),
                    Chain.serializeHead(newHead),
                )
                if (legacy.readHead() != newHead) throw SnapshotStoreException("Logical head read-back mismatch")
                // Only metadata/layout checks: daily backup never re-downloads old object bytes.
                verifyBackupMetadata(effectiveManifest)
            } catch (failure: Exception) {
                try {
                    legacy.rollbackHeadIfSafe(newHead, expectedHead, onProgress)
                    onProgress("Rolled back logical head after ${failure.message}")
                } catch (rollback: Exception) {
                    failure.addSuppressed(rollback)
                    onProgress("Head rollback failed: ${rollback.message}; old representations remain available")
                }
                throw failure
            }
            onProgress("Committed logical snapshot ${effectiveManifest.snapshotId} representation=${effectiveManifest.representationId}")
            newHead
        }
    }

    /**
     * R2 跨次断点续传（v2 logical advance）：沿用 T0 已打包分卷、已序列化 representation 与 catalog，
     * 校验远端 head 未变后跳过已传卷并原子发布新 head。
     */
    fun commitAdvanceFromCheckpoint(
        record: SnapshotCheckpointStore.Record,
        upload: SnapshotCommitCoordinator.UploadObject,
        representationFile: File,
        catalogFile: File?,
        resumeGrant: SnapshotCommitCoordinator.ResumeGrant,
        publishHead: Boolean = true,
        onProgress: (String) -> Unit = {},
    ): Chain.SnapshotHead {
        require(record.mode == SnapshotCheckpointStore.MODE_V2) {
            "Expected v2 checkpoint mode, actual=${record.mode}"
        }
        require(resumeGrant.objectId == record.`object`.objectId && upload.`object` == record.`object`) {
            "Checkpoint objectId mismatch"
        }
        val repId = requireNotNull(record.representationId) { "Missing v2 representationId in checkpoint" }
        val checksumText = requireNotNull(record.manifestChecksumText) { "Missing v2 checksumText in checkpoint" }
        val expectedHeadId = requireNotNull(record.expectedHeadId) { "Missing v2 expectedHeadId in checkpoint" }
        val expectedRepId = requireNotNull(record.expectedRepresentationId) { "Missing v2 expectedRepresentationId in checkpoint" }

        val atStart = legacy.readHead()
        if (atStart?.snapshots?.get(record.dataType) == record.snapshotId &&
            atStart.representations[record.dataType] == repId
        ) {
            onProgress("Resume v2: representation $repId already published in head (idempotent)")
            return atStart
        }
        if (atStart == null ||
            atStart.snapshots[record.dataType] != expectedHeadId ||
            atStart.representations[record.dataType] != expectedRepId
        ) {
            throw CheckpointHeadMismatchException(
                "Remote head changed since v2 checkpoint created: actual=${atStart?.snapshots?.get(record.dataType)}/${atStart?.representations?.get(record.dataType)} expected=$expectedHeadId/$expectedRepId"
            )
        }
        val newHead = atStart.copy(
            schemaVersion = 2,
            snapshots = atStart.snapshots + (record.dataType to record.snapshotId),
            representations = atStart.representations + (record.dataType to repId),
        )

        if (!representationFile.isFile || representationFile.length() != record.manifestSize) {
            throw CheckpointLocalCorruptionException("Local v2 representation spool missing or size mismatch: ${representationFile.path}")
        }
        val actualRepSha = try {
            SnapshotCheckpointStore.sha256File(representationFile)
        } catch (e: InterruptedIOException) {
            throw e
        } catch (e: IOException) {
            throw CheckpointLocalCorruptionException("Failed to hash local v2 representation spool: ${e.message}")
        }
        if (!actualRepSha.equals(record.manifestSha256, ignoreCase = true)) {
            throw CheckpointLocalCorruptionException("Local v2 representation spool SHA-256 mismatch: ${representationFile.path}")
        }
        if (checksumText != checksumText(actualRepSha, repId)) {
            throw CheckpointLocalCorruptionException("Local v2 representation checksumText mismatch: $repId")
        }
        val catalogRef = record.catalogRef
        if (catalogRef != null) {
            val catFile = catalogFile?.takeIf { it.isFile }
                ?: throw CheckpointLocalCorruptionException("Missing local v2 catalog spool")
            if (catFile.length() != catalogRef.size) {
                throw CheckpointLocalCorruptionException("Local v2 catalog spool size mismatch: ${catFile.path}")
            }
            val actualCatSha = try {
                SnapshotCheckpointStore.sha256File(catFile)
            } catch (e: InterruptedIOException) {
                throw e
            } catch (e: IOException) {
                throw CheckpointLocalCorruptionException("Failed to hash local v2 catalog spool: ${e.message}")
            }
            if (!actualCatSha.equals(catalogRef.sha256, ignoreCase = true)) {
                throw CheckpointLocalCorruptionException("Local v2 catalog spool SHA-256 mismatch: ${catFile.path}")
            }
        }

        val obj = record.`object`
        val existing = store.listEntriesStrict(legacy.objectDir(obj.objectId))
        var activeRepresentationFile = representationFile
        var representationFileSynced = true
        val effectiveObj = legacy.uploadObjectWithResume(
            obj = obj,
            upload = upload.copy(preverifiedMd5 = false),
            existingEntries = existing,
            resumeGrant = resumeGrant,
            forceVerifyMd5 = true,
            onManifestFileUpdated = { updated ->
                if (updated != null) {
                    activeRepresentationFile = updated
                    representationFileSynced = true
                } else {
                    representationFileSynced = false
                }
            },
            onProgress = onProgress,
        )
        if (effectiveObj != obj && !representationFileSynced) {
            throw SnapshotStoreException(
                "Adaptive re-split updated v2 object ${effectiveObj.objectId} without an updated representation spool"
            )
        }
        legacy.verifyLayout(effectiveObj)

        if (catalogRef != null) {
            val catFile = requireNotNull(catalogFile?.takeIf { it.isFile }) { "Missing local v2 catalog spool" }
            val catPath = catalogPath(catalogRef)
            if (!store.existsStrict(catPath)) {
                store.writeNewBytesStreamStrict(catPath, "application/json; charset=utf-8") { out ->
                    catFile.inputStream().use { it.copyTo(out) }
                }
            }
            if (readCatalog(catalogRef) == null) {
                throw SnapshotStoreException("Resumed v2 member catalog read-back failed: $catPath")
            }
            onProgress("Resume v2: verified catalog ${catalogRef.path} bytes=${catalogRef.size}")
        }

        val repPath = representationPath(repId)
        if (!store.existsStrict(repPath)) {
            store.writeNewBytesStreamStrict(repPath, "application/json; charset=utf-8") { out ->
                activeRepresentationFile.inputStream().use { it.copyTo(out) }
            }
        }
        val effectiveChecksumText = if (effectiveObj != obj) {
            checksumText(SnapshotCheckpointStore.sha256File(activeRepresentationFile), repId)
        } else {
            checksumText(actualRepSha, repId)
        }
        val cksumPath = checksumPath(repId)
        if (store.existsStrict(cksumPath)) {
            if (store.readTextStrict(cksumPath) != effectiveChecksumText) {
                throw SnapshotStoreException("Immutable representation checksum already differs: $cksumPath")
            }
        } else {
            store.writeNewTextStrict(cksumPath, effectiveChecksumText)
        }
        val verifiedManifest = readRepresentation(repId)
            ?: throw SnapshotStoreException("Resumed v2 representation read-back failed: $repPath")
        if (verifiedManifest.representationId != repId ||
            verifiedManifest.snapshotId != record.snapshotId ||
            verifiedManifest.dataType != record.dataType ||
            verifiedManifest.compressionType != record.compressionType ||
            effectiveObj !in verifiedManifest.objects
        ) {
            throw SnapshotStoreException("Resumed v2 representation metadata mismatch: $repPath")
        }
        verifyBackupMetadata(verifiedManifest)
        onProgress("Resume v2: verified representation $repId")

        return synchronized(SnapshotCommitCoordinator.lockFor(baseDir)) {
            if (legacy.readHead() != atStart) {
                throw CheckpointHeadMismatchException("Snapshot head changed before v2 resumed publication")
            }
            if (!publishHead) {
                onProgress("Staged resumed logical snapshot ${record.snapshotId} representation=$repId for batch head publication")
                return@synchronized newHead
            }
            try {
                store.replaceTextIfMatchStrict(
                    legacy.headPath(),
                    Chain.serializeHead(atStart),
                    Chain.serializeHead(newHead),
                )
                if (legacy.readHead() != newHead) throw SnapshotStoreException("Logical head read-back mismatch")
                verifyBackupMetadata(verifiedManifest)
            } catch (failure: Exception) {
                try {
                    legacy.rollbackHeadIfSafe(newHead, atStart, onProgress)
                    onProgress("Rolled back logical head after ${failure.message}")
                } catch (rollback: Exception) {
                    failure.addSuppressed(rollback)
                    onProgress("Head rollback failed: ${rollback.message}; old representations remain available")
                }
                throw failure
            }
            onProgress("Committed resumed logical snapshot ${record.snapshotId} representation=$repId")
            newHead
        }
    }

    private fun listing(dir: String): Map<String, SnapshotRemoteStore.RemoteEntry> {
        val entries = store.listEntriesStrict(dir) ?: throw SnapshotStoreException("Missing metadata directory: $dir")
        if (entries.map { it.name }.distinct().size != entries.size || entries.any { !Chain.isSafeRelativePath(it.name) || '/' in it.name || it.size < 0 }) {
            throw SnapshotStoreException("Invalid/duplicate metadata listing: $dir")
        }
        return entries.associateBy { it.name }
    }
    private class CountedInput(input: InputStream) : FilterInputStream(input) {
        var bytes = 0L
        override fun read(): Int = `in`.read().also { if (it >= 0) bytes = Math.addExact(bytes, 1L) }
        override fun read(buffer: ByteArray, offset: Int, length: Int): Int = `in`.read(buffer, offset, length).also { if (it > 0) bytes = Math.addExact(bytes, it.toLong()) }
    }
    companion object {
        fun checksumText(hash: String, representationId: String) = "$hash  $representationId.json\n"
        fun sha256(text: String) = hex(MessageDigest.getInstance("SHA-256").digest(text.toByteArray(Charsets.UTF_8)))
        private fun hex(bytes: ByteArray) = bytes.joinToString("") { "%02x".format(it.toInt() and 255) }
        private fun strictReader(input: InputStream) = InputStreamReader(input, Charsets.UTF_8.newDecoder()
            .onMalformedInput(CodingErrorAction.REPORT).onUnmappableCharacter(CodingErrorAction.REPORT))
    }
}
