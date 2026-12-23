package com.xayah.core.util

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.IOException
import java.io.InputStream
import java.io.InterruptedIOException
import java.nio.file.Files
import java.security.MessageDigest
import java.util.Locale
import com.xayah.core.util.FileSnapshotChainUtil as Chain
import com.xayah.core.util.PackageLogicalSnapshot as Logical

class SnapshotCheckpointResumeTest {

    private class FakeRemoteStore : SnapshotRemoteStore {
        val files = linkedMapOf<String, ByteArray>()
        val dirs = linkedSetOf<String>()
        val ops = mutableListOf<String>()
        val pacingCalls = mutableListOf<Int>()
        var failUpload: ((String) -> Boolean)? = null
        var customUploadHandler: ((localFile: File, remoteDir: String, options: SnapshotRemoteStore.UploadOptions) -> Boolean)? = null

        override fun awaitInterPartPacing(partIndex: Int, onStatus: (String) -> Unit) {
            if (partIndex > 0) {
                pacingCalls += partIndex
            }
        }

        private fun norm(p: String) = p.trimEnd('/')
        private fun parent(p: String): String {
            val n = norm(p)
            val idx = n.lastIndexOf('/')
            return if (idx <= 0) "" else n.substring(0, idx)
        }

        override fun existsStrict(path: String): Boolean {
            ops += "exists:${norm(path)}"
            return norm(path) in files || norm(path) in dirs
        }

        override fun listEntriesStrict(dir: String): List<SnapshotRemoteStore.RemoteEntry>? {
            val d = norm(dir)
            ops += "list:$d"
            if (d !in dirs) return null
            val children = mutableListOf<SnapshotRemoteStore.RemoteEntry>()
            files.keys.filter { parent(it) == d }.forEach {
                children += SnapshotRemoteStore.RemoteEntry(it.substringAfterLast('/'), files.getValue(it).size.toLong(), false)
            }
            dirs.filter { it != d && parent(it) == d }.forEach {
                children += SnapshotRemoteStore.RemoteEntry(it.substringAfterLast('/'), -1L, true)
            }
            return children.sortedBy { it.name }
        }

        override fun readTextStrict(path: String): String? {
            ops += "read:${norm(path)}"
            return files[norm(path)]?.toString(Charsets.UTF_8)
        }

        override fun openInputStreamStrict(path: String): InputStream? {
            ops += "get:${norm(path)}"
            return files[norm(path)]?.let(::ByteArrayInputStream)
        }

        override fun writeNewTextStrict(path: String, text: String) {
            val p = norm(path)
            if (p in files) throw IOException("already exists: $p")
            mkdirsStrict(parent(p))
            ops += "write:$p"
            files[p] = text.toByteArray(Charsets.UTF_8)
        }

        override fun writeNewBytesStreamStrict(
            path: String,
            contentType: String,
            producer: (java.io.OutputStream) -> Unit,
        ) {
            val out = ByteArrayOutputStream()
            producer(out)
            val p = norm(path)
            if (p in files) throw IOException("already exists: $p")
            mkdirsStrict(parent(p))
            ops += "writeStream:$p"
            files[p] = out.toByteArray()
        }

        override fun uploadNewFileStrict(localFile: File, remoteDir: String, onUploading: (Long, Long) -> Unit) {
            uploadNewFileStrict(localFile, remoteDir, SnapshotRemoteStore.UploadOptions(), onUploading)
        }

        override fun uploadNewFileStrict(
            localFile: File,
            remoteDir: String,
            options: SnapshotRemoteStore.UploadOptions,
            onUploading: (Long, Long) -> Unit,
        ) {
            val p = "${norm(remoteDir)}/${localFile.name}"
            if (p in files) throw IOException("already exists: $p")
            mkdirsStrict(remoteDir)
            ops += "upload:$p"
            if (customUploadHandler?.invoke(localFile, remoteDir, options) == true) return
            if (failUpload?.invoke(p) == true) throw IOException("injected upload failure: $p")
            files[p] = localFile.readBytes()
            onUploading(localFile.length(), localFile.length())
        }

        override fun replaceTextStrict(path: String, text: String) {
            val p = norm(path)
            mkdirsStrict(parent(p))
            ops += "replace:$p"
            files[p] = text.toByteArray(Charsets.UTF_8)
        }

        override fun deleteFileStrict(path: String) {
            val p = norm(path)
            ops += "delete:$p"
            files.remove(p)
        }

        override fun deleteDirRecursivelyStrict(dir: String) {
            val d = norm(dir)
            ops += "deleteDir:$d"
            files.keys.removeIf { it == d || it.startsWith("$d/") }
            dirs.removeIf { it == d || it.startsWith("$d/") }
        }

        override fun mkdirsStrict(dir: String) {
            var cur = norm(dir)
            while (cur.isNotEmpty()) {
                dirs += cur
                cur = parent(cur)
            }
        }
    }

    private fun md5(vararg parts: ByteArray): String {
        val d = MessageDigest.getInstance("MD5")
        parts.forEach { d.update(it) }
        return d.digest().joinToString("") { "%02x".format(it) }
    }

    private fun sha256(text: String): String =
        MessageDigest.getInstance("SHA-256").digest(text.toByteArray()).joinToString("") { "%02x".format(it) }

    @Test
    fun r2ResumesCrossRunSkippingUploadedPartsAndCleaningTruncatedPartial() {
        val cpRoot = Files.createTempDirectory("r2-cp-v1").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val remote = FakeRemoteStore()
        val coordinator = SnapshotCommitCoordinator(remote, "/remote")

        val slotKey = cpStore.slotKey("cloudA", "/remote", "com.app", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        val partData = listOf(
            "user.tar.zst.part.aaa" to "part-1-content-aaaa".toByteArray(),
            "user.tar.zst.part.aab" to "part-2-content-bbbb".toByteArray(),
            "user.tar.zst.part.aac" to "part-3-content-cccc".toByteArray(),
            "user.tar.zst.part.aad" to "part-4-content-dddd".toByteArray(),
        )
        val partFiles = partData.associate { (name, bytes) ->
            name to File(staging, name).apply { writeBytes(bytes) }
        }
        val obj = Chain.SnapshotObject(
            objectId = "snap1_base",
            archiveName = "user.tar.zst",
            md5 = md5(*partData.map { it.second }.toTypedArray()),
            totalSize = partData.sumOf { it.second.size.toLong() },
            parts = partData.map { Chain.ObjectPart(it.first, it.second.size.toLong()) },
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "snap1",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.app",
            compressionType = "ZSTD",
            entries = listOf(Chain.SnapshotEntry("a.txt", Chain.EntryType.FILE, 10, 1, 0b110100100, 1000, 1000, contentSha256 = sha256("a"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val manifestSpool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (manifestSize, manifestSha256) = cpStore.writeSpoolAndHash(manifestSpool) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
        }
        val record = SnapshotCheckpointStore.Record(
            cloudName = "cloudA",
            remotePath = "/remote",
            packageName = "com.app",
            userId = 0,
            dataType = "user",
            mode = SnapshotCheckpointStore.MODE_V1,
            createdAt = 1000L,
            updatedAt = 1000L,
            expiresAt = cpStore.defaultExpiresAt(1000L),
            snapshotId = "snap1",
            expectedHeadId = null,
            compressionType = "ZSTD",
            sourceDataBytes = 10L,
            displayBytes = obj.totalSize,
            `object` = obj,
            md5Text = "${obj.md5}  user.tar.zst\n",
            manifestSha256 = manifestSha256,
            manifestSize = manifestSize,
        )
        cpStore.save(slotKey, record)

        // Run 1: Parts 1 & 2 succeed; part 3 fails leaving a 5-byte truncated file on remote!
        remote.failUpload = { path ->
            if (path.endsWith("part.aac")) {
                remote.files[path] = "trunc".toByteArray()
                true
            } else false
        }
        val grant1 = SnapshotCommitCoordinator.ResumeGrant(
            objectId = obj.objectId,
            onPartUploaded = { cpStore.markPartUploaded(slotKey, it) },
            onMd5Uploaded = { cpStore.markMd5Uploaded(slotKey) },
        )
        assertThrows(IOException::class.java) {
            coordinator.commit(
                manifest = manifest,
                uploads = mapOf(obj.objectId to SnapshotCommitCoordinator.UploadObject(obj, partFiles, record.md5Text, true)),
                expectedHeadId = null,
                resumeGrant = grant1,
                preCompressedManifestFile = manifestSpool,
            )
        }
        assertNull("Head must not be published on interrupted run", coordinator.readHead())
        val afterCrash = cpStore.load("cloudA", "/remote", "com.app", 0, "user")
        assertNotNull(afterCrash)
        assertEquals(setOf("user.tar.zst.part.aaa", "user.tar.zst.part.aab"), afterCrash!!.record.uploadedParts)
        assertTrue(cpStore.validateLocalArtifacts(afterCrash).valid)

        // Run 2 (simulated process restart with fresh coordinator & checkpoint reload):
        remote.failUpload = null
        remote.ops.clear()
        val freshCoordinator = SnapshotCommitCoordinator(remote, "/remote")
        val reloaded = cpStore.load("cloudA", "/remote", "com.app", 0, "user")!!
        val grant2 = SnapshotCommitCoordinator.ResumeGrant(
            objectId = reloaded.record.`object`.objectId,
            uploadedParts = reloaded.record.uploadedParts,
            md5Uploaded = reloaded.record.md5Uploaded,
            onPartUploaded = { cpStore.markPartUploaded(slotKey, it) },
            onMd5Uploaded = { cpStore.markMd5Uploaded(slotKey) },
        )
        val publishedHead = freshCoordinator.commitFromCheckpoint(
            record = reloaded.record,
            upload = SnapshotCommitCoordinator.UploadObject(reloaded.record.`object`, cpStore.partFilesMap(reloaded), reloaded.record.md5Text, true),
            compressedManifestFile = reloaded.manifestFile,
            resumeGrant = grant2,
        )

        assertEquals("snap1", publishedHead.snapshots["user"])
        // Parts 1 & 2 MUST have been skipped (0 uploads for aaa/aab)!
        assertTrue("part.aaa must be skipped", remote.ops.none { it == "upload:/remote/objects/snap1_base/user.tar.zst.part.aaa" })
        assertTrue("part.aab must be skipped", remote.ops.none { it == "upload:/remote/objects/snap1_base/user.tar.zst.part.aab" })
        // Truncated part 3 MUST have been deleted and re-uploaded, and part 4 uploaded!
        assertTrue(remote.ops.contains("delete:/remote/objects/snap1_base/user.tar.zst.part.aac"))
        assertTrue(remote.ops.contains("upload:/remote/objects/snap1_base/user.tar.zst.part.aac"))
        assertTrue(remote.ops.contains("upload:/remote/objects/snap1_base/user.tar.zst.part.aad"))
        // Full remote content & manifest integrity verification
        freshCoordinator.verifyObjectRemote(obj, "ZSTD")
        assertEquals(manifest, freshCoordinator.readManifest("snap1"))
    }

    @Test
    fun r2InvalidatesCheckpointWhenRemoteHeadChangedAndMakesZeroRemoteMutations() {
        val cpRoot = Files.createTempDirectory("r2-head-change").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val remote = FakeRemoteStore()
        val coordinator = SnapshotCommitCoordinator(remote, "/remote")

        // Remote head already moved to "s_newer"
        val newerHead = Chain.SnapshotHead(snapshots = mapOf("user" to "s_newer"))
        remote.files[coordinator.headPath()] = Chain.serializeHead(newerHead).toByteArray()

        val slotKey = cpStore.slotKey("cloudA", "/remote", "com.app", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        val partFile = File(staging, "user.tar.zst.part.aaa").apply { writeText("old-bytes") }
        val obj = Chain.SnapshotObject(
            objectId = "stale_base",
            archiveName = "user.tar.zst",
            md5 = md5(partFile.readBytes()),
            totalSize = partFile.length(),
            parts = listOf(Chain.ObjectPart(partFile.name, partFile.length())),
        )
        val manifestSpool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME).apply {
            writeText("dummy-compressed")
        }
        val record = SnapshotCheckpointStore.Record(
            cloudName = "cloudA",
            remotePath = "/remote",
            packageName = "com.app",
            userId = 0,
            dataType = "user",
            mode = SnapshotCheckpointStore.MODE_V1,
            createdAt = 1000L,
            updatedAt = 1000L,
            expiresAt = cpStore.defaultExpiresAt(1000L),
            snapshotId = "s_stale",
            expectedHeadId = "s_old", // does NOT match "s_newer"
            compressionType = "ZSTD",
            sourceDataBytes = 10L,
            displayBytes = obj.totalSize,
            `object` = obj,
            md5Text = "${obj.md5}  user.tar.zst\n",
            manifestSha256 = SnapshotCheckpointStore.sha256File(manifestSpool),
            manifestSize = manifestSpool.length(),
        )
        cpStore.save(slotKey, record)

        remote.ops.clear()
        assertThrows(CheckpointHeadMismatchException::class.java) {
            coordinator.commitFromCheckpoint(
                record = record,
                upload = SnapshotCommitCoordinator.UploadObject(obj, mapOf(partFile.name to partFile), record.md5Text, true),
                compressedManifestFile = manifestSpool,
                resumeGrant = SnapshotCommitCoordinator.ResumeGrant(objectId = obj.objectId),
            )
        }
        // Remote head unchanged, zero writes/deletes
        assertEquals(newerHead, coordinator.readHead())
        assertTrue(remote.ops.none { it.startsWith("upload:") || it.startsWith("write") || it.startsWith("delete") || it.startsWith("replace") })
    }

    @Test
    fun unknownUnreferencedRemoteObjectAndUnknownExtraFilesAreStrictlyRefusedWithZeroDeletion() {
        val remote = FakeRemoteStore()
        val coordinator = SnapshotCommitCoordinator(remote, "/remote")
        val tmpDir = Files.createTempDirectory("r2-unknown").toFile().apply { deleteOnExit() }
        val p1 = File(tmpDir, "user.tar.part.aaa").apply { writeText("hello") }
        val obj = Chain.SnapshotObject(
            objectId = "obj_unknown",
            archiveName = "user.tar",
            md5 = md5(p1.readBytes()),
            totalSize = p1.length(),
            parts = listOf(Chain.ObjectPart(p1.name, p1.length())),
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "s1",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.app",
            compressionType = "TAR",
            entries = listOf(Chain.SnapshotEntry("a", Chain.EntryType.FILE, 5, 1, 0b110100100, 1000, 1000, contentSha256 = sha256("hello"))),
            base = obj,
            ancestorIds = emptyList(),
        )

        // Case 1: Pre-existing unreferenced object dir with NO matching resumeGrant -> refused, ZERO deletion!
        remote.mkdirsStrict("/remote/objects/obj_unknown")
        remote.files["/remote/objects/obj_unknown/user.tar.part.aaa"] = "foreign".toByteArray()
        remote.ops.clear()
        assertThrows(SnapshotStoreException::class.java) {
            coordinator.commit(
                manifest = manifest,
                uploads = mapOf(obj.objectId to SnapshotCommitCoordinator.UploadObject(obj, mapOf(p1.name to p1), "${obj.md5}\n", true)),
                resumeGrant = SnapshotCommitCoordinator.ResumeGrant(objectId = "different_object_id"),
            )
        }
        assertTrue("Unknown unreferenced dir must suffer ZERO deletions", remote.ops.none { it.startsWith("delete") })
        assertEquals("foreign", remote.files["/remote/objects/obj_unknown/user.tar.part.aaa"]?.toString(Charsets.UTF_8))

        // Case 2: Matching resumeGrant, but remote dir contains an unknown extra file -> refused, ZERO deletion!
        remote.files["/remote/objects/obj_unknown/rogue.bin"] = "unknown".toByteArray()
        remote.ops.clear()
        assertThrows(SnapshotStoreException::class.java) {
            coordinator.commit(
                manifest = manifest,
                uploads = mapOf(obj.objectId to SnapshotCommitCoordinator.UploadObject(obj, mapOf(p1.name to p1), "${obj.md5}\n", true)),
                resumeGrant = SnapshotCommitCoordinator.ResumeGrant(objectId = obj.objectId),
            )
        }
        assertTrue("Unknown extra file must abort with ZERO deletions", remote.ops.none { it.startsWith("delete") })
        assertTrue("/remote/objects/obj_unknown/rogue.bin" in remote.files)
    }

    @Test
    fun r2ResumesV2LogicalAdvanceFromCheckpoint() {
        val cpRoot = Files.createTempDirectory("r2-cp-v2").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val remote = FakeRemoteStore()
        val legacy = SnapshotCommitCoordinator(remote, "/remote")
        val logicalStore = PackageLogicalSnapshotStore(remote, "/remote")

        // Seed v2 r0 head
        val tmpDir = Files.createTempDirectory("r2-v2-seed").toFile().apply { deleteOnExit() }
        val f0 = File(tmpDir, "old.tar").apply { writeText("old") }
        val obj0 = Chain.SnapshotObject("old", "old.tar", md5(f0.readBytes()), f0.length(), listOf(Chain.ObjectPart("old.tar", f0.length())))
        val entry0 = Chain.SnapshotEntry("a.txt", Chain.EntryType.FILE, 3, 1, 384, 1000, 1000, contentSha256 = sha256("old"), dev = 1, inode = 1)
        val baseV1 = Chain.SnapshotManifest(
            snapshotId = "s0",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.app",
            compressionType = "TAR",
            entries = listOf(entry0),
            base = obj0,
            ancestorIds = emptyList(),
        )
        legacy.commit(baseV1, mapOf("old" to SnapshotCommitCoordinator.UploadObject(obj0, mapOf("old.tar" to f0), "${obj0.md5}\n")))
        val r0Build = Logical.flatten(baseV1, "r0") { null }
        r0Build.manifest.catalogs.forEach { ref ->
            remote.writeNewTextStrict(logicalStore.catalogPath(ref), Logical.serializeCatalog(r0Build.memberCatalogs.getValue(ref.objectId)))
        }
        val r0Text = Logical.serializeManifest(r0Build.manifest)
        remote.writeNewTextStrict(logicalStore.representationPath("r0"), r0Text)
        remote.writeNewTextStrict(logicalStore.checksumPath("r0"), PackageLogicalSnapshotStore.checksumText(PackageLogicalSnapshotStore.sha256(r0Text), "r0"))
        val head0 = Chain.SnapshotHead(2, mapOf("user" to "s0"), mapOf("user" to "r0"))
        remote.replaceTextStrict(legacy.headPath(), Chain.serializeHead(head0))

        // Prepare v2 advance with 2 split parts
        val slotKey = cpStore.slotKey("cloudA", "/remote", "com.app", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        val p1 = File(staging, "new.tar.part.aaa").apply { writeText("new-part-1") }
        val p2 = File(staging, "new.tar.part.aab").apply { writeText("new-part-2") }
        val obj1 = Chain.SnapshotObject(
            objectId = "s1_delta",
            archiveName = "new.tar",
            md5 = md5(p1.readBytes(), p2.readBytes()),
            totalSize = p1.length() + p2.length(),
            parts = listOf(Chain.ObjectPart(p1.name, p1.length()), Chain.ObjectPart(p2.name, p2.length())),
        )
        val entry1 = Chain.SnapshotEntry("a.txt", Chain.EntryType.FILE, 3, 2, 384, 1000, 1000, contentSha256 = sha256("new"), dev = 1, inode = 2)
        val catalog1 = Logical.MemberCatalog(
            objectId = obj1.objectId,
            members = listOf(SnapshotTar.Member("a.txt", 3, entry1.contentSha256!!, null)),
        )
        val build1 = Logical.advance(r0Build.manifest, listOf(entry1), "s1", "r1", 2000L, obj1, catalog1)
        val manifestSpool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (mSize, mSha) = cpStore.writeSpoolAndHash(manifestSpool) { out ->
            out.bufferedWriter(Charsets.UTF_8).use { Logical.writeManifest(build1.manifest, it) }
        }
        val catRef = build1.manifest.catalogs.single { it.objectId == obj1.objectId }
        val catSpool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.CATALOG_SPOOL_NAME)
        cpStore.writeSpoolAndHash(catSpool) { out ->
            out.write(Logical.serializeCatalog(catalog1).toByteArray(Charsets.UTF_8))
        }
        val record = SnapshotCheckpointStore.Record(
            cloudName = "cloudA",
            remotePath = "/remote",
            packageName = "com.app",
            userId = 0,
            dataType = "user",
            mode = SnapshotCheckpointStore.MODE_V2,
            createdAt = 2000L,
            updatedAt = 2000L,
            expiresAt = cpStore.defaultExpiresAt(2000L),
            snapshotId = "s1",
            representationId = "r1",
            expectedHeadId = "s0",
            expectedRepresentationId = "r0",
            compressionType = "TAR",
            sourceDataBytes = 3L,
            displayBytes = build1.manifest.objects.sumOf { it.totalSize },
            `object` = obj1,
            md5Text = "${obj1.md5}  new.tar\n",
            manifestSha256 = mSha,
            manifestSize = mSize,
            manifestChecksumText = PackageLogicalSnapshotStore.checksumText(mSha, "r1"),
            catalogSpoolName = SnapshotCheckpointStore.CATALOG_SPOOL_NAME,
            catalogRef = catRef,
        )
        cpStore.save(slotKey, record)

        // Simulate run 1 uploaded part 1 then crashed before part 2
        remote.mkdirsStrict("/remote/objects/s1_delta")
        remote.files["/remote/objects/s1_delta/${p1.name}"] = p1.readBytes()
        cpStore.markPartUploaded(slotKey, p1.name)

        // Run 2 resumes v2 cleanly skipping part 1
        remote.ops.clear()
        val loaded = cpStore.loadBySlotKey(slotKey)!!
        assertTrue(cpStore.validateLocalArtifacts(loaded).valid)
        val head1 = logicalStore.commitAdvanceFromCheckpoint(
            record = loaded.record,
            upload = SnapshotCommitCoordinator.UploadObject(obj1, cpStore.partFilesMap(loaded), record.md5Text, true),
            representationFile = loaded.manifestFile,
            catalogFile = loaded.catalogFile,
            resumeGrant = SnapshotCommitCoordinator.ResumeGrant(
                objectId = obj1.objectId,
                uploadedParts = loaded.record.uploadedParts,
                md5Uploaded = loaded.record.md5Uploaded,
                onPartUploaded = { cpStore.markPartUploaded(slotKey, it) },
                onMd5Uploaded = { cpStore.markMd5Uploaded(slotKey) },
            ),
        )

        assertEquals("s1", head1.snapshots["user"])
        assertEquals("r1", head1.representations["user"])
        assertTrue(remote.ops.none { it == "upload:/remote/objects/s1_delta/${p1.name}" })
        assertTrue(remote.ops.contains("upload:/remote/objects/s1_delta/${p2.name}"))
        assertEquals(build1.manifest, logicalStore.readRepresentation("r1"))
    }

    @Test
    fun checkpointStorePurgesExpiredAndDetectsCorruptLocalArtifacts() {
        var now = 1_000_000L
        val cpRoot = Files.createTempDirectory("r2-expiry").toFile().apply { deleteOnExit() }
        val store = SnapshotCheckpointStore(cpRoot, ttlMs = 10_000L, clockMs = { now })

        val key = store.slotKey("c", "/r", "com.pkg", 0, "user")
        val staging = store.prepareFreshSlot(key)
        val p1 = File(staging, "a.part.aaa").apply { writeText("abc") }
        val manifest = File(store.slotDir(key), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME).apply { writeText("manifest") }
        val obj = Chain.SnapshotObject("o1", "a", md5(p1.readBytes()), p1.length(), listOf(Chain.ObjectPart("a.part.aaa", p1.length())))
        store.save(
            key,
            SnapshotCheckpointStore.Record(
                cloudName = "c",
                remotePath = "/r",
                packageName = "com.pkg",
                userId = 0,
                dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V1,
                createdAt = now,
                updatedAt = now,
                expiresAt = store.defaultExpiresAt(now),
                snapshotId = "s1",
                compressionType = "ZSTD",
                sourceDataBytes = 3L,
                displayBytes = 3L,
                `object` = obj,
                md5Text = "${obj.md5}\n",
                manifestSha256 = SnapshotCheckpointStore.sha256File(manifest),
                manifestSize = manifest.length(),
            ),
        )
        assertEquals(1, store.listForCloud("c", "/r").size)

        // Corrupt local manifest -> validation rejects
        manifest.writeText("tampered")
        assertFalse(store.validateLocalArtifacts(store.loadBySlotKey(key)!!).valid)

        // Advance past TTL -> load returns null and purgeExpired removes directory
        now += 20_000L
        assertNull(store.loadBySlotKey(key))
        assertEquals(1, store.purgeExpired())
        assertFalse(store.slotDir(key).exists())
    }

    @Test
    fun computeAdaptiveSubPartSizeMatchesRealWorldStallCeilings() {
        val oneGiB = 1024L * 1024L * 1024L
        val halfGiB = 512L * 1024L * 1024L
        val realStall = 522_715_136L // 498.5 MiB observed in log_20261222_101716.txt

        // 1 GiB stalled at 498.5 MiB -> 3 equal sub-parts (~341.3 MiB each, comfortably < 498.5 MiB!)
        val subFor1GiB = SnapshotCommitCoordinator.computeAdaptiveSubPartSize(oneGiB, realStall)!!
        assertTrue("Sub-part ($subFor1GiB) must be well below 498.5 MiB stall wall", subFor1GiB < 400L * 1024L * 1024L)
        assertTrue("Sub-part ($subFor1GiB) should split into 3 parts (~341 MiB), not 4×256 MiB", subFor1GiB > 300L * 1024L * 1024L)
        assertEquals(3, ((oneGiB + subFor1GiB - 1L) / subFor1GiB).toInt())

        // 1 GiB stalled at 700 MiB -> 2 equal sub-parts (512 MiB)
        val subFor700MiB = SnapshotCommitCoordinator.computeAdaptiveSubPartSize(oneGiB, 700L * 1024L * 1024L)!!
        assertEquals(halfGiB, subFor700MiB)

        // 512 MiB stalled at 498.5 MiB -> 2 equal sub-parts (256 MiB)
        val subFor512MiB = SnapshotCommitCoordinator.computeAdaptiveSubPartSize(halfGiB, realStall)!!
        assertEquals(256L * 1024L * 1024L, subFor512MiB)

        // Part already <= minSubPartBytes (128 MiB) -> returns null (no further split)
        assertNull(SnapshotCommitCoordinator.computeAdaptiveSubPartSize(128L * 1024L * 1024L, 64L * 1024L * 1024L))
    }

    @Test
    fun adaptiveSinglePartResplitV1PreservesUploadedPartsRewritesManifestAndPassesRestoreVerify() {
        val cpRoot = Files.createTempDirectory("adaptive-v1").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val remote = FakeRemoteStore()
        val coordinator = SnapshotCommitCoordinator(remote, "/remote")

        val slotKey = cpStore.slotKey("cloudA", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        val partBytes = listOf(
            "user.tar.zst.part.aaa" to ByteArray(4096) { (it % 251).toByte() },
            "user.tar.zst.part.aab" to ByteArray(4096) { ((it + 17) % 251).toByte() },
            "user.tar.zst.part.aac" to ByteArray(4096) { ((it + 37) % 251).toByte() },
            "user.tar.zst.part.aad" to ByteArray(4096) { ((it + 73) % 251).toByte() },
        )
        partBytes.forEach { (name, bytes) -> File(staging, name).writeBytes(bytes) }
        val originalCombined = ByteArrayOutputStream().apply {
            partBytes.forEach { write(it.second) }
        }.toByteArray()

        val obj = Chain.SnapshotObject(
            objectId = "snap1_base",
            archiveName = "user.tar.zst",
            md5 = md5(originalCombined),
            totalSize = originalCombined.size.toLong(),
            parts = partBytes.map { Chain.ObjectPart(it.first, it.second.size.toLong()) },
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "snap1",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.tencent.mm",
            compressionType = "ZSTD",
            entries = listOf(Chain.SnapshotEntry("msg.db", Chain.EntryType.FILE, 100, 1, 384, 1000, 1000, contentSha256 = sha256("msg"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val manifestSpool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (mSize, mSha) = cpStore.writeSpoolAndHash(manifestSpool) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
        }
        val record = SnapshotCheckpointStore.Record(
            cloudName = "cloudA",
            remotePath = "/remote",
            packageName = "com.tencent.mm",
            userId = 0,
            dataType = "user",
            mode = SnapshotCheckpointStore.MODE_V1,
            createdAt = 1000L,
            updatedAt = 1000L,
            expiresAt = cpStore.defaultExpiresAt(1000L),
            snapshotId = "snap1",
            expectedHeadId = null,
            compressionType = "ZSTD",
            sourceDataBytes = 100L,
            displayBytes = obj.totalSize,
            `object` = obj,
            md5Text = "${obj.md5}  user.tar.zst\n",
            manifestSha256 = mSha,
            manifestSize = mSize,
        )
        cpStore.save(slotKey, record)

        // Pre-seed parts aaa & aab as already uploaded (like parts 1..8 on real device)
        remote.mkdirsStrict("/remote/objects/snap1_base")
        remote.files["/remote/objects/snap1_base/user.tar.zst.part.aaa"] = partBytes[0].second
        remote.files["/remote/objects/snap1_base/user.tar.zst.part.aab"] = partBytes[1].second
        cpStore.markPartUploaded(slotKey, "user.tar.zst.part.aaa")
        cpStore.markPartUploaded(slotKey, "user.tar.zst.part.aab")

        // Simulate part.aac hitting a hard 2000-byte (~48.8%) ceiling, while sub-parts and part.aad succeed!
        remote.customUploadHandler = { localFile, remoteDir, options ->
            if (localFile.name == "user.tar.zst.part.aac") {
                assertTrue("Adaptive resplit abort option must be enabled", options.abortOnRepeatedSameOffsetStall)
                throw UploadRepeatedStallException(
                    remotePath = "$remoteDir/${localFile.name}",
                    stalledAtBytes = 2000L,
                    expectedBytes = localFile.length(),
                    repeatCount = 2,
                    message = "simulated deterministic mid-stream stall at 2000B",
                )
            }
            false
        }

        val reloaded = cpStore.loadBySlotKey(slotKey)!!
        val resplitConfig = SnapshotCommitCoordinator.AdaptiveResplitConfig(
            minSubPartBytes = 512L,
            maxSubPartBytes = 2048L,
            alignBytes = 128L,
            minMidStreamStallBytes = 512L,
        )
        val grant = SnapshotCommitCoordinator.ResumeGrant(
            objectId = obj.objectId,
            uploadedParts = reloaded.record.uploadedParts,
            md5Uploaded = reloaded.record.md5Uploaded,
            onPartUploaded = { cpStore.markPartUploaded(slotKey, it) },
            onMd5Uploaded = { cpStore.markMd5Uploaded(slotKey) },
            adaptiveResplit = resplitConfig,
            onAdaptiveResplit = { oldPart, targetSize ->
                val res = cpStore.replacePartWithSubParts(slotKey, oldPart, targetSize, minFreeMarginBytes = 0L)
                SnapshotCommitCoordinator.AdaptiveResplitOutcome(res.updatedObject, res.allPartFiles, res.subParts, res.manifestFile)
            },
        )

        val head = coordinator.commitFromCheckpoint(
            record = reloaded.record,
            upload = SnapshotCommitCoordinator.UploadObject(reloaded.record.`object`, cpStore.partFilesMap(reloaded), reloaded.record.md5Text, true),
            compressedManifestFile = reloaded.manifestFile,
            resumeGrant = grant,
        )

        assertEquals("snap1", head.snapshots["user"])
        // Uploaded parts aaa & aab MUST stay untouched; part.aac replaced by 3 sub-parts; part.aad stayed unsplit!
        assertTrue(remote.ops.none { it == "upload:/remote/objects/snap1_base/user.tar.zst.part.aaa" })
        assertTrue(remote.ops.none { it == "upload:/remote/objects/snap1_base/user.tar.zst.part.aab" })
        assertFalse("Original stalled part.aac must not exist remotely", "/remote/objects/snap1_base/user.tar.zst.part.aac" in remote.files)
        assertFalse("Superseded local part.aac must be removed to reclaim disk space", File(staging, "user.tar.zst.part.aac").exists())
        assertTrue("/remote/objects/snap1_base/user.tar.zst.part.aad" in remote.files)

        val committedManifest = coordinator.readManifest("snap1")!!
        val committedPartNames = committedManifest.base.parts.map { it.name }
        assertEquals(
            listOf(
                "user.tar.zst.part.aaa",
                "user.tar.zst.part.aab",
                "user.tar.zst.part.aac.s00",
                "user.tar.zst.part.aac.s01",
                "user.tar.zst.part.aac.s02",
                "user.tar.zst.part.aad",
            ),
            committedPartNames,
        )
        // Restore verification: streaming all remote parts in manifest order MUST reproduce exact original bytes & MD5!
        val restored = ByteArrayOutputStream()
        coordinator.verifyObjectRemote(committedManifest.base, "ZSTD", sink = restored)
        assertTrue("Restored stream must match original archive byte-for-byte", originalCombined.contentEquals(restored.toByteArray()))
    }

    @Test
    fun adaptiveSessionCeilingLearnedAfterTwoStalledPartsProactivelySplitsSubsequentParts() {
        val cpRoot = Files.createTempDirectory("adaptive-learn").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val remote = FakeRemoteStore()
        val coordinator = SnapshotCommitCoordinator(remote, "/remote")

        val slotKey = cpStore.slotKey("cloudA", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        val partBytes = listOf(
            "user.tar.zst.part.aaa" to ByteArray(4096) { 1 },
            "user.tar.zst.part.aab" to ByteArray(4096) { 2 },
            "user.tar.zst.part.aac" to ByteArray(4096) { 3 },
        )
        partBytes.forEach { (name, bytes) -> File(staging, name).writeBytes(bytes) }
        val originalCombined = ByteArrayOutputStream().apply { partBytes.forEach { write(it.second) } }.toByteArray()
        val obj = Chain.SnapshotObject(
            objectId = "learn_base",
            archiveName = "user.tar.zst",
            md5 = md5(originalCombined),
            totalSize = originalCombined.size.toLong(),
            parts = partBytes.map { Chain.ObjectPart(it.first, it.second.size.toLong()) },
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "s_learn",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.tencent.mm",
            compressionType = "ZSTD",
            entries = listOf(Chain.SnapshotEntry("a", Chain.EntryType.FILE, 10, 1, 384, 1000, 1000, contentSha256 = sha256("a"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val manifestSpool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (mSize, mSha) = cpStore.writeSpoolAndHash(manifestSpool) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
        }
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "cloudA",
                remotePath = "/remote",
                packageName = "com.tencent.mm",
                userId = 0,
                dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V1,
                createdAt = 1000L,
                updatedAt = 1000L,
                expiresAt = cpStore.defaultExpiresAt(1000L),
                snapshotId = "s_learn",
                compressionType = "ZSTD",
                sourceDataBytes = 10L,
                displayBytes = obj.totalSize,
                `object` = obj,
                md5Text = "${obj.md5}  user.tar.zst\n",
                manifestSha256 = mSha,
                manifestSize = mSize,
            ),
        )

        // Server rejects ANY file > 2000 bytes with repeated stall at 2000B
        val attemptedParts = mutableListOf<String>()
        remote.customUploadHandler = { localFile, remoteDir, _ ->
            attemptedParts += localFile.name
            if (localFile.length() > 2000L) {
                throw UploadRepeatedStallException(
                    remotePath = "$remoteDir/${localFile.name}",
                    stalledAtBytes = 2000L,
                    expectedBytes = localFile.length(),
                    repeatCount = 2,
                    message = "server ceiling 2000B",
                )
            }
            false
        }

        val resplitConfig = SnapshotCommitCoordinator.AdaptiveResplitConfig(
            minSubPartBytes = 512L,
            maxSubPartBytes = 2048L,
            alignBytes = 128L,
            minMidStreamStallBytes = 512L,
            sessionLearnThreshold = 2,
        )
        val grant = SnapshotCommitCoordinator.ResumeGrant(
            objectId = obj.objectId,
            onPartUploaded = { cpStore.markPartUploaded(slotKey, it) },
            onMd5Uploaded = { cpStore.markMd5Uploaded(slotKey) },
            adaptiveResplit = resplitConfig,
            onAdaptiveResplit = { oldPart, targetSize ->
                val res = cpStore.replacePartWithSubParts(slotKey, oldPart, targetSize, minFreeMarginBytes = 0L)
                SnapshotCommitCoordinator.AdaptiveResplitOutcome(res.updatedObject, res.allPartFiles, res.subParts, res.manifestFile)
            },
        )

        val loaded = cpStore.loadBySlotKey(slotKey)!!
        coordinator.commit(
            manifest = manifest,
            uploads = mapOf(obj.objectId to SnapshotCommitCoordinator.UploadObject(obj, cpStore.partFilesMap(loaded), loaded.record.md5Text, true)),
            expectedHeadId = null,
            resumeGrant = grant,
            preCompressedManifestFile = manifestSpool,
        )

        // aaa and aab hit the ceiling once each; after 2 stalls, aac MUST be proactively split BEFORE any upload attempt!
        assertTrue("part.aaa attempted before split", "user.tar.zst.part.aaa" in attemptedParts)
        assertTrue("part.aab attempted before split", "user.tar.zst.part.aab" in attemptedParts)
        assertFalse("part.aac must be proactively split without wasting a stall attempt", "user.tar.zst.part.aac" in attemptedParts)
        val committed = coordinator.readManifest("s_learn")!!
        assertEquals(9, committed.base.parts.size)
        val restored = ByteArrayOutputStream()
        coordinator.verifyObjectRemote(committed.base, "ZSTD", sink = restored)
        assertTrue(originalCombined.contentEquals(restored.toByteArray()))
    }

    @Test
    fun adaptiveResplitV2LogicalAdvanceUpdatesRepresentationAndChecksumAndSurvivesMidSubPartCrash() {
        val cpRoot = Files.createTempDirectory("adaptive-v2").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val remote = FakeRemoteStore()
        val legacy = SnapshotCommitCoordinator(remote, "/remote")
        val logicalStore = PackageLogicalSnapshotStore(remote, "/remote")

        // Seed v2 r0 head
        val seedDir = Files.createTempDirectory("adaptive-v2-seed").toFile().apply { deleteOnExit() }
        val f0 = File(seedDir, "old.tar").apply { writeText("old") }
        val obj0 = Chain.SnapshotObject("old", "old.tar", md5(f0.readBytes()), f0.length(), listOf(Chain.ObjectPart("old.tar", f0.length())))
        val entry0 = Chain.SnapshotEntry("a.txt", Chain.EntryType.FILE, 3, 1, 384, 1000, 1000, contentSha256 = sha256("old"), dev = 1, inode = 1)
        val baseV1 = Chain.SnapshotManifest(
            snapshotId = "s0", dataType = "user", createdAt = 1000L, archivePrefix = "com.app",
            compressionType = "TAR", entries = listOf(entry0), base = obj0, ancestorIds = emptyList(),
        )
        legacy.commit(baseV1, mapOf("old" to SnapshotCommitCoordinator.UploadObject(obj0, mapOf("old.tar" to f0), "${obj0.md5}\n")))
        val r0Build = Logical.flatten(baseV1, "r0") { null }
        r0Build.manifest.catalogs.forEach { ref ->
            remote.writeNewTextStrict(logicalStore.catalogPath(ref), Logical.serializeCatalog(r0Build.memberCatalogs.getValue(ref.objectId)))
        }
        val r0Text = Logical.serializeManifest(r0Build.manifest)
        remote.writeNewTextStrict(logicalStore.representationPath("r0"), r0Text)
        remote.writeNewTextStrict(logicalStore.checksumPath("r0"), PackageLogicalSnapshotStore.checksumText(PackageLogicalSnapshotStore.sha256(r0Text), "r0"))
        remote.replaceTextStrict(legacy.headPath(), Chain.serializeHead(Chain.SnapshotHead(2, mapOf("user" to "s0"), mapOf("user" to "r0"))))

        // Prepare v2 checkpoint with 1 large part that will stall and re-split
        val slotKey = cpStore.slotKey("cloudA", "/remote", "com.app", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        val p1Bytes = ByteArray(4096) { (it % 239).toByte() }
        val p1 = File(staging, "new.tar").apply { writeBytes(p1Bytes) }
        val obj1 = Chain.SnapshotObject("s1_delta", "new.tar", md5(p1Bytes), p1Bytes.size.toLong(), listOf(Chain.ObjectPart("new.tar", p1Bytes.size.toLong())))
        val entry1 = Chain.SnapshotEntry("a.txt", Chain.EntryType.FILE, 3, 2, 384, 1000, 1000, contentSha256 = sha256("new"), dev = 1, inode = 2)
        val catalog1 = Logical.MemberCatalog(objectId = obj1.objectId, members = listOf(SnapshotTar.Member("a.txt", 3, entry1.contentSha256!!, null)))
        val build1 = Logical.advance(r0Build.manifest, listOf(entry1), "s1", "r1", 2000L, obj1, catalog1)
        val manifestSpool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (mSize, mSha) = cpStore.writeSpoolAndHash(manifestSpool) { out ->
            out.bufferedWriter(Charsets.UTF_8).use { Logical.writeManifest(build1.manifest, it) }
        }
        val catRef = build1.manifest.catalogs.single { it.objectId == obj1.objectId }
        val catSpool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.CATALOG_SPOOL_NAME)
        cpStore.writeSpoolAndHash(catSpool) { out -> out.write(Logical.serializeCatalog(catalog1).toByteArray(Charsets.UTF_8)) }
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "cloudA", remotePath = "/remote", packageName = "com.app", userId = 0, dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V2, createdAt = 2000L, updatedAt = 2000L, expiresAt = cpStore.defaultExpiresAt(2000L),
                snapshotId = "s1", representationId = "r1", expectedHeadId = "s0", expectedRepresentationId = "r0",
                compressionType = "TAR", sourceDataBytes = 3L, displayBytes = build1.manifest.objects.sumOf { it.totalSize },
                `object` = obj1, md5Text = "${obj1.md5}  new.tar\n",
                manifestSha256 = mSha, manifestSize = mSize,
                manifestChecksumText = PackageLogicalSnapshotStore.checksumText(mSha, "r1"),
                catalogSpoolName = SnapshotCheckpointStore.CATALOG_SPOOL_NAME, catalogRef = catRef,
            ),
        )

        val resplitConfig = SnapshotCommitCoordinator.AdaptiveResplitConfig(
            minSubPartBytes = 512L, maxSubPartBytes = 2048L, alignBytes = 128L, minMidStreamStallBytes = 512L,
        )

        // Run 1: new.tar stalls at 2000B -> re-splits to new.tar.part.s00/s01/s02 -> s00 uploads -> crash on s01!
        remote.customUploadHandler = { localFile, remoteDir, _ ->
            when (localFile.name) {
                "new.tar" -> throw UploadRepeatedStallException("$remoteDir/new.tar", 2000L, localFile.length(), 2, "stall")
                "new.tar.part.s01" -> throw IOException("simulated mid-subpart crash")
                else -> false
            }
        }
        val loaded1 = cpStore.loadBySlotKey(slotKey)!!
        assertThrows(IOException::class.java) {
            logicalStore.commitAdvanceFromCheckpoint(
                record = loaded1.record,
                upload = SnapshotCommitCoordinator.UploadObject(loaded1.record.`object`, cpStore.partFilesMap(loaded1), loaded1.record.md5Text, true),
                representationFile = loaded1.manifestFile,
                catalogFile = loaded1.catalogFile,
                resumeGrant = SnapshotCommitCoordinator.ResumeGrant(
                    objectId = obj1.objectId,
                    onPartUploaded = { cpStore.markPartUploaded(slotKey, it) },
                    onMd5Uploaded = { cpStore.markMd5Uploaded(slotKey) },
                    adaptiveResplit = resplitConfig,
                    onAdaptiveResplit = { oldPart, targetSize ->
                        val res = cpStore.replacePartWithSubParts(slotKey, oldPart, targetSize, minFreeMarginBytes = 0L)
                        SnapshotCommitCoordinator.AdaptiveResplitOutcome(res.updatedObject, res.allPartFiles, res.subParts, res.manifestFile)
                    },
                ),
            )
        }

        // Verify checkpoint after crash already persisted sub-parts + s00 uploaded + valid rewritten manifest spool!
        val afterCrash = cpStore.loadBySlotKey(slotKey)!!
        assertTrue("Checkpoint must stay valid after mid-subpart crash", cpStore.validateLocalArtifacts(afterCrash).valid)
        assertEquals(setOf("new.tar.part.s00"), afterCrash.record.uploadedParts)
        assertEquals(listOf("new.tar.part.s00", "new.tar.part.s01", "new.tar.part.s02"), afterCrash.record.`object`.parts.map { it.name })

        // Run 2: resume cleanly skips s00, uploads s01 & s02, uploads rewritten v2 representation & matching SHA-256!
        remote.customUploadHandler = null
        remote.ops.clear()
        val head1 = logicalStore.commitAdvanceFromCheckpoint(
            record = afterCrash.record,
            upload = SnapshotCommitCoordinator.UploadObject(afterCrash.record.`object`, cpStore.partFilesMap(afterCrash), afterCrash.record.md5Text, true),
            representationFile = afterCrash.manifestFile,
            catalogFile = afterCrash.catalogFile,
            resumeGrant = SnapshotCommitCoordinator.ResumeGrant(
                objectId = obj1.objectId,
                uploadedParts = afterCrash.record.uploadedParts,
                md5Uploaded = afterCrash.record.md5Uploaded,
                onPartUploaded = { cpStore.markPartUploaded(slotKey, it) },
                onMd5Uploaded = { cpStore.markMd5Uploaded(slotKey) },
                adaptiveResplit = resplitConfig,
                onAdaptiveResplit = { oldPart, targetSize ->
                    val res = cpStore.replacePartWithSubParts(slotKey, oldPart, targetSize, minFreeMarginBytes = 0L)
                    SnapshotCommitCoordinator.AdaptiveResplitOutcome(res.updatedObject, res.allPartFiles, res.subParts, res.manifestFile)
                },
            ),
        )
        assertEquals("s1", head1.snapshots["user"])
        assertEquals("r1", head1.representations["user"])
        assertTrue("s00 must be skipped on resume", remote.ops.none { it == "upload:/remote/objects/s1_delta/new.tar.part.s00" })
        assertTrue(remote.ops.contains("upload:/remote/objects/s1_delta/new.tar.part.s01"))
        assertTrue(remote.ops.contains("upload:/remote/objects/s1_delta/new.tar.part.s02"))

        val readBack = logicalStore.readRepresentation("r1")!!
        val restored = ByteArrayOutputStream()
        legacy.verifyObjectRemote(readBack.objects.single { it.objectId == "s1_delta" }, "TAR", sink = restored)
        assertTrue("Restored v2 bytes must match original archive", p1Bytes.contentEquals(restored.toByteArray()))
    }

    @Test
    fun validateLocalArtifactsRejectsSameSizeTamperingOfUnuploadedUploadedPartAndMd5Sidecar() {
        val cpRoot = Files.createTempDirectory("r2-tamper-validate").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })

        val slotKey = cpStore.slotKey("cloudA", "/remote", "com.app", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        val part1Orig = "part-1-original!".toByteArray()
        val part2Orig = "part-2-original!".toByteArray()
        val p1 = File(staging, "user.tar.zst.part.aaa").apply { writeBytes(part1Orig) }
        val p2 = File(staging, "user.tar.zst.part.aab").apply { writeBytes(part2Orig) }
        val obj = Chain.SnapshotObject(
            objectId = "tamper_base",
            archiveName = "user.tar.zst",
            md5 = md5(part1Orig, part2Orig),
            totalSize = part1Orig.size.toLong() + part2Orig.size.toLong(),
            parts = listOf(
                Chain.ObjectPart(p1.name, p1.length()),
                Chain.ObjectPart(p2.name, p2.length()),
            ),
        )
        val manifestSpool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME).apply {
            writeText("compressed-manifest-payload")
        }
        val baseRecord = SnapshotCheckpointStore.Record(
            cloudName = "cloudA",
            remotePath = "/remote",
            packageName = "com.app",
            userId = 0,
            dataType = "user",
            mode = SnapshotCheckpointStore.MODE_V1,
            createdAt = 1000L,
            updatedAt = 1000L,
            expiresAt = cpStore.defaultExpiresAt(1000L),
            snapshotId = "snap1",
            expectedHeadId = null,
            compressionType = "ZSTD",
            sourceDataBytes = 10L,
            displayBytes = obj.totalSize,
            `object` = obj,
            md5Text = "${obj.md5}  user.tar.zst\n",
            manifestSha256 = SnapshotCheckpointStore.sha256File(manifestSpool),
            manifestSize = manifestSpool.length(),
            uploadedParts = setOf(p1.name),
        )
        cpStore.save(slotKey, baseRecord)

        // Baseline: unmodified checkpoint passes validation.
        assertTrue(cpStore.validateLocalArtifacts(cpStore.loadBySlotKey(slotKey)!!).valid)

        // Case 1: Same-size modification of un-uploaded local part (part.aab).
        val part2Tampered = "part-2-TAMPERED!".toByteArray()
        assertEquals(part2Orig.size, part2Tampered.size)
        p2.writeBytes(part2Tampered)
        val unuploadedResult = cpStore.validateLocalArtifacts(cpStore.loadBySlotKey(slotKey)!!)
        assertFalse("Same-size tampered un-uploaded part must fail validation", unuploadedResult.valid)
        assertTrue(
            "Reason must report MD5 mismatch, got: ${unuploadedResult.reason}",
            unuploadedResult.reason.orEmpty().contains("MD5 mismatch", ignoreCase = true),
        )
        p2.writeBytes(part2Orig)
        assertTrue(cpStore.validateLocalArtifacts(cpStore.loadBySlotKey(slotKey)!!).valid)

        // Case 2: Same-size modification of already-uploaded local part (part.aaa in uploadedParts).
        val part1Tampered = "part-1-TAMPERED!".toByteArray()
        assertEquals(part1Orig.size, part1Tampered.size)
        p1.writeBytes(part1Tampered)
        val uploadedResult = cpStore.validateLocalArtifacts(cpStore.loadBySlotKey(slotKey)!!)
        assertFalse("Same-size tampered already-uploaded part must fail validation", uploadedResult.valid)
        assertTrue(
            "Reason must report MD5 mismatch, got: ${uploadedResult.reason}",
            uploadedResult.reason.orEmpty().contains("MD5 mismatch", ignoreCase = true),
        )
        p1.writeBytes(part1Orig)
        assertTrue(cpStore.validateLocalArtifacts(cpStore.loadBySlotKey(slotKey)!!).valid)

        // Case 3: Same-size modification of md5Text sidecar in checkpoint record.
        val flippedFirstChar = if (obj.md5.startsWith("0")) "1" else "0"
        val tamperedMd5 = flippedFirstChar + obj.md5.substring(1)
        assertEquals(obj.md5.length, tamperedMd5.length)
        cpStore.save(slotKey, baseRecord.copy(md5Text = "$tamperedMd5  user.tar.zst\n"))
        val sidecarResult = cpStore.validateLocalArtifacts(cpStore.loadBySlotKey(slotKey)!!)
        assertFalse("Tampered md5Text sidecar must fail validation", sidecarResult.valid)
        assertTrue(
            "Reason must report sidecar mismatch, got: ${sidecarResult.reason}",
            sidecarResult.reason.orEmpty().contains("sidecar", ignoreCase = true),
        )
    }

    @Test
    fun commitFromCheckpointV1RejectsSameSizeTamperedPartEvenWithPreverifiedMd5True() {
        val cpRoot = Files.createTempDirectory("r2-v1-tamper").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val remote = FakeRemoteStore()
        val coordinator = SnapshotCommitCoordinator(remote, "/remote")

        val slotKey = cpStore.slotKey("cloudA", "/remote", "com.app", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        val part1Orig = "part-1-content-aaaa".toByteArray()
        val part2Orig = "part-2-content-bbbb".toByteArray()
        val p1 = File(staging, "user.tar.zst.part.aaa").apply { writeBytes(part1Orig) }
        val p2 = File(staging, "user.tar.zst.part.aab").apply { writeBytes(part2Orig) }
        val obj = Chain.SnapshotObject(
            objectId = "snap1_base",
            archiveName = "user.tar.zst",
            md5 = md5(part1Orig, part2Orig),
            totalSize = part1Orig.size.toLong() + part2Orig.size.toLong(),
            parts = listOf(
                Chain.ObjectPart(p1.name, p1.length()),
                Chain.ObjectPart(p2.name, p2.length()),
            ),
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "snap1",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.app",
            compressionType = "ZSTD",
            entries = listOf(Chain.SnapshotEntry("a.txt", Chain.EntryType.FILE, 10, 1, 0b110100100, 1000, 1000, contentSha256 = sha256("a"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val manifestSpool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (mSize, mSha) = cpStore.writeSpoolAndHash(manifestSpool) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
        }
        val record = SnapshotCheckpointStore.Record(
            cloudName = "cloudA",
            remotePath = "/remote",
            packageName = "com.app",
            userId = 0,
            dataType = "user",
            mode = SnapshotCheckpointStore.MODE_V1,
            createdAt = 1000L,
            updatedAt = 1000L,
            expiresAt = cpStore.defaultExpiresAt(1000L),
            snapshotId = "snap1",
            expectedHeadId = null,
            compressionType = "ZSTD",
            sourceDataBytes = 10L,
            displayBytes = obj.totalSize,
            `object` = obj,
            md5Text = "${obj.md5}  user.tar.zst\n",
            manifestSha256 = mSha,
            manifestSize = mSize,
            uploadedParts = setOf(p1.name),
        )
        cpStore.save(slotKey, record)

        // Subcase A: Remote dir does not exist yet (e.g. crash before first upload) + same-size tampering + preverifiedMd5 = true.
        val part2Tampered = "part-2-CORRUPT-bbbb".toByteArray()
        assertEquals(part2Orig.size, part2Tampered.size)
        p2.writeBytes(part2Tampered)

        val reloaded = cpStore.loadBySlotKey(slotKey)!!
        val grant = SnapshotCommitCoordinator.ResumeGrant(
            objectId = obj.objectId,
            uploadedParts = reloaded.record.uploadedParts,
            md5Uploaded = false,
        )
        val uploadWithPreverifiedTrue = SnapshotCommitCoordinator.UploadObject(
            `object` = reloaded.record.`object`,
            partFiles = cpStore.partFilesMap(reloaded),
            md5Text = reloaded.record.md5Text,
            preverifiedMd5 = true,
        )
        remote.ops.clear()
        val exNoRemoteDir = assertThrows(SnapshotStoreException::class.java) {
            coordinator.commitFromCheckpoint(
                record = reloaded.record,
                upload = uploadWithPreverifiedTrue,
                compressedManifestFile = reloaded.manifestFile,
                resumeGrant = grant,
            )
        }
        assertTrue(exNoRemoteDir.message.orEmpty().contains("md5 mismatch", ignoreCase = true))
        assertNull("Head must not be published", coordinator.readHead())
        assertNull("Manifest must not be published", coordinator.readManifest("snap1"))
        assertTrue(
            "Tampered part must not be uploaded",
            remote.ops.none { it.startsWith("upload:") || it.startsWith("write") || it.startsWith("replace:") },
        )

        // Subcase B: Remote dir already has part.aaa uploaded from Run 1 + same-size tampering + preverifiedMd5 = true.
        remote.mkdirsStrict("/remote/objects/snap1_base")
        remote.files["/remote/objects/snap1_base/${p1.name}"] = part1Orig
        remote.ops.clear()
        val exWithRemoteDir = assertThrows(SnapshotStoreException::class.java) {
            coordinator.commitFromCheckpoint(
                record = reloaded.record,
                upload = uploadWithPreverifiedTrue,
                compressedManifestFile = reloaded.manifestFile,
                resumeGrant = grant,
            )
        }
        assertTrue(exWithRemoteDir.message.orEmpty().contains("md5 mismatch", ignoreCase = true))
        assertNull("Head must not be published", coordinator.readHead())
        assertNull("Manifest must not be published", coordinator.readManifest("snap1"))
        assertFalse("Tampered part.aab must not exist remotely", "/remote/objects/snap1_base/${p2.name}" in remote.files)
        assertTrue(
            "No remote uploads or metadata writes allowed after MD5 mismatch",
            remote.ops.none { it.startsWith("upload:") || it.startsWith("write") || it.startsWith("replace:") || it.startsWith("delete") },
        )

        // Positive regression: restoring original bytes passes validation and commits cleanly.
        p2.writeBytes(part2Orig)
        assertTrue(cpStore.validateLocalArtifacts(cpStore.loadBySlotKey(slotKey)!!).valid)
        val publishedHead = coordinator.commitFromCheckpoint(
            record = reloaded.record,
            upload = uploadWithPreverifiedTrue,
            compressedManifestFile = reloaded.manifestFile,
            resumeGrant = grant,
        )
        assertEquals("snap1", publishedHead.snapshots["user"])
        coordinator.verifyObjectRemote(obj, "ZSTD")
    }

    @Test
    fun commitAdvanceFromCheckpointV2RejectsSameSizeTamperedPartEvenWithPreverifiedMd5True() {
        val cpRoot = Files.createTempDirectory("r2-v2-tamper").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val remote = FakeRemoteStore()
        val legacy = SnapshotCommitCoordinator(remote, "/remote")
        val logicalStore = PackageLogicalSnapshotStore(remote, "/remote")

        // Seed v2 r0 head
        val seedDir = Files.createTempDirectory("r2-v2-tamper-seed").toFile().apply { deleteOnExit() }
        val f0 = File(seedDir, "old.tar").apply { writeText("old") }
        val obj0 = Chain.SnapshotObject("old", "old.tar", md5(f0.readBytes()), f0.length(), listOf(Chain.ObjectPart("old.tar", f0.length())))
        val entry0 = Chain.SnapshotEntry("a.txt", Chain.EntryType.FILE, 3, 1, 384, 1000, 1000, contentSha256 = sha256("old"), dev = 1, inode = 1)
        val baseV1 = Chain.SnapshotManifest(
            snapshotId = "s0", dataType = "user", createdAt = 1000L, archivePrefix = "com.app",
            compressionType = "TAR", entries = listOf(entry0), base = obj0, ancestorIds = emptyList(),
        )
        legacy.commit(baseV1, mapOf("old" to SnapshotCommitCoordinator.UploadObject(obj0, mapOf("old.tar" to f0), "${obj0.md5}\n")))
        val r0Build = Logical.flatten(baseV1, "r0") { null }
        r0Build.manifest.catalogs.forEach { ref ->
            remote.writeNewTextStrict(logicalStore.catalogPath(ref), Logical.serializeCatalog(r0Build.memberCatalogs.getValue(ref.objectId)))
        }
        val r0Text = Logical.serializeManifest(r0Build.manifest)
        remote.writeNewTextStrict(logicalStore.representationPath("r0"), r0Text)
        remote.writeNewTextStrict(logicalStore.checksumPath("r0"), PackageLogicalSnapshotStore.checksumText(PackageLogicalSnapshotStore.sha256(r0Text), "r0"))
        val head0 = Chain.SnapshotHead(2, mapOf("user" to "s0"), mapOf("user" to "r0"))
        remote.replaceTextStrict(legacy.headPath(), Chain.serializeHead(head0))

        // Prepare v2 advance with 2 parts
        val slotKey = cpStore.slotKey("cloudA", "/remote", "com.app", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        val p1Orig = "new-part-1-aaaa".toByteArray()
        val p2Orig = "new-part-2-bbbb".toByteArray()
        val p1 = File(staging, "new.tar.part.aaa").apply { writeBytes(p1Orig) }
        val p2 = File(staging, "new.tar.part.aab").apply { writeBytes(p2Orig) }
        val obj1 = Chain.SnapshotObject(
            objectId = "s1_delta",
            archiveName = "new.tar",
            md5 = md5(p1Orig, p2Orig),
            totalSize = p1Orig.size.toLong() + p2Orig.size.toLong(),
            parts = listOf(Chain.ObjectPart(p1.name, p1.length()), Chain.ObjectPart(p2.name, p2.length())),
        )
        val entry1 = Chain.SnapshotEntry("a.txt", Chain.EntryType.FILE, 3, 2, 384, 1000, 1000, contentSha256 = sha256("new"), dev = 1, inode = 2)
        val catalog1 = Logical.MemberCatalog(
            objectId = obj1.objectId,
            members = listOf(SnapshotTar.Member("a.txt", 3, entry1.contentSha256!!, null)),
        )
        val build1 = Logical.advance(r0Build.manifest, listOf(entry1), "s1", "r1", 2000L, obj1, catalog1)
        val manifestSpool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (mSize, mSha) = cpStore.writeSpoolAndHash(manifestSpool) { out ->
            out.bufferedWriter(Charsets.UTF_8).use { Logical.writeManifest(build1.manifest, it) }
        }
        val catRef = build1.manifest.catalogs.single { it.objectId == obj1.objectId }
        val catSpool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.CATALOG_SPOOL_NAME)
        cpStore.writeSpoolAndHash(catSpool) { out ->
            out.write(Logical.serializeCatalog(catalog1).toByteArray(Charsets.UTF_8))
        }
        val record = SnapshotCheckpointStore.Record(
            cloudName = "cloudA",
            remotePath = "/remote",
            packageName = "com.app",
            userId = 0,
            dataType = "user",
            mode = SnapshotCheckpointStore.MODE_V2,
            createdAt = 2000L,
            updatedAt = 2000L,
            expiresAt = cpStore.defaultExpiresAt(2000L),
            snapshotId = "s1",
            representationId = "r1",
            expectedHeadId = "s0",
            expectedRepresentationId = "r0",
            compressionType = "TAR",
            sourceDataBytes = 3L,
            displayBytes = build1.manifest.objects.sumOf { it.totalSize },
            `object` = obj1,
            md5Text = "${obj1.md5}  new.tar\n",
            manifestSha256 = mSha,
            manifestSize = mSize,
            manifestChecksumText = PackageLogicalSnapshotStore.checksumText(mSha, "r1"),
            catalogSpoolName = SnapshotCheckpointStore.CATALOG_SPOOL_NAME,
            catalogRef = catRef,
            uploadedParts = setOf(p1.name),
        )
        cpStore.save(slotKey, record)

        // Run 1 uploaded part 1 remotely, then between runs local part 2 is overwritten with same byte length.
        remote.mkdirsStrict("/remote/objects/s1_delta")
        remote.files["/remote/objects/s1_delta/${p1.name}"] = p1Orig
        val p2Tampered = "new-part-2-EVIL".toByteArray()
        assertEquals(p2Orig.size, p2Tampered.size)
        p2.writeBytes(p2Tampered)

        val loaded = cpStore.loadBySlotKey(slotKey)!!
        assertFalse(cpStore.validateLocalArtifacts(loaded).valid)

        remote.ops.clear()
        val ex = assertThrows(SnapshotStoreException::class.java) {
            logicalStore.commitAdvanceFromCheckpoint(
                record = loaded.record,
                upload = SnapshotCommitCoordinator.UploadObject(obj1, cpStore.partFilesMap(loaded), record.md5Text, preverifiedMd5 = true),
                representationFile = loaded.manifestFile,
                catalogFile = loaded.catalogFile,
                resumeGrant = SnapshotCommitCoordinator.ResumeGrant(
                    objectId = obj1.objectId,
                    uploadedParts = loaded.record.uploadedParts,
                    md5Uploaded = loaded.record.md5Uploaded,
                ),
            )
        }
        assertTrue(ex.message.orEmpty().contains("md5 mismatch", ignoreCase = true))
        assertEquals("Head must remain at r0", head0, legacy.readHead())
        assertNull("Representation r1 must not be published", logicalStore.readRepresentation("r1"))
        assertFalse("Tampered part.aab must not exist remotely", "/remote/objects/s1_delta/${p2.name}" in remote.files)
        assertTrue(
            "No remote uploads or metadata writes allowed after MD5 mismatch",
            remote.ops.none { it.startsWith("upload:") || it.startsWith("write") || it.startsWith("replace:") || it.startsWith("delete") },
        )
    }

    @Test
    fun adaptiveResplitAbortsWithFixedOffsetStallExceptionWhenSubPartStallsAtSameAbsoluteOriginOffset() {
        val cpRoot = Files.createTempDirectory("cp-fixed-offset").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)

        // Simulate 120 KiB original part stalling at 58 KiB (scaled analog of 1 GiB stalling at 522.7 MB):
        // re-split into 3 x 40 KiB -> s00 [0..40KiB) succeeds, s01 [40KiB..80KiB) stalls at 18.5 KiB ->
        // abs offset = 40 KiB + 18.5 KiB = 58.5 KiB (same absolute byte offset within 5% tolerance!).
        val origBytes = ByteArray(120 * 1024) { ((it * 31) % 251).toByte() }
        val p1 = File(staging, "user.tar.zst.part.aai").apply { writeBytes(origBytes) }
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar.zst",
            md5 = md5(origBytes),
            totalSize = origBytes.size.toLong(),
            parts = listOf(Chain.ObjectPart(p1.name, p1.length())),
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "s1",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.tencent.mm",
            compressionType = "ZSTD",
            entries = listOf(Chain.SnapshotEntry("msg.db", Chain.EntryType.FILE, 100, 1, 384, 1000, 1000, contentSha256 = sha256("msg"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val spool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (mSize, mSha) = cpStore.writeSpoolAndHash(spool) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
        }
        val record = SnapshotCheckpointStore.Record(
            cloudName = "dav",
            remotePath = "/remote",
            packageName = "com.tencent.mm",
            userId = 0,
            dataType = "user",
            mode = SnapshotCheckpointStore.MODE_V1,
            createdAt = 1000L,
            updatedAt = 1000L,
            expiresAt = cpStore.defaultExpiresAt(1000L),
            snapshotId = "s1",
            expectedHeadId = null,
            compressionType = "ZSTD",
            sourceDataBytes = origBytes.size.toLong(),
            displayBytes = origBytes.size.toLong(),
            `object` = obj,
            md5Text = "${obj.md5}  user.tar.zst\n",
            manifestSha256 = mSha,
            manifestSize = mSize,
        )
        cpStore.save(slotKey, record)

        val resplitCalls = mutableListOf<String>()
        val progressLogs = mutableListOf<String>()
        val remote = FakeRemoteStore()
        remote.customUploadHandler = { localFile, remoteDir, _ ->
            when (localFile.name) {
                "user.tar.zst.part.aai" -> throw UploadRepeatedStallException(
                    remotePath = "$remoteDir/${localFile.name}",
                    stalledAtBytes = 58L * 1024L,
                    expectedBytes = localFile.length(),
                    repeatCount = 2,
                    message = "stalled at 58 KiB",
                )
                "user.tar.zst.part.aai.s01" -> throw UploadRepeatedStallException(
                    remotePath = "$remoteDir/${localFile.name}",
                    stalledAtBytes = 18L * 1024L + 512L, // 40 KiB + 18.5 KiB = 58.5 KiB
                    expectedBytes = localFile.length(),
                    repeatCount = 2,
                    message = "stalled at 18.5 KiB",
                )
                else -> false
            }
        }
        val coordinator = SnapshotCommitCoordinator(remote, "/remote")
        val loaded = cpStore.loadBySlotKey(slotKey)!!
        val ex = assertThrows(UploadFixedOffsetStallException::class.java) {
            coordinator.commitFromCheckpoint(
                record = loaded.record,
                upload = SnapshotCommitCoordinator.UploadObject(
                    `object` = loaded.record.`object`,
                    partFiles = cpStore.partFilesMap(loaded),
                    md5Text = loaded.record.md5Text,
                ),
                compressedManifestFile = loaded.manifestFile,
                resumeGrant = SnapshotCommitCoordinator.ResumeGrant(
                    objectId = obj.objectId,
                    uploadedParts = loaded.record.uploadedParts,
                    md5Uploaded = loaded.record.md5Uploaded,
                    onPartUploaded = { cpStore.markPartUploaded(slotKey, it) },
                    onMd5Uploaded = { cpStore.markMd5Uploaded(slotKey) },
                    adaptiveResplit = SnapshotCommitCoordinator.AdaptiveResplitConfig(
                        minSubPartBytes = 16L * 1024L,
                        maxSubPartBytes = 64L * 1024L,
                        alignBytes = 4L * 1024L,
                        maxResplitDepth = 2,
                        minMidStreamStallBytes = 4L * 1024L,
                    ),
                    onAdaptiveResplit = { oldName, targetBytes ->
                        resplitCalls += oldName
                        val res = cpStore.replacePartWithSubParts(slotKey, oldName, targetBytes)
                        SnapshotCommitCoordinator.AdaptiveResplitOutcome(
                            updatedObject = res.updatedObject,
                            updatedPartFiles = res.allPartFiles,
                            subParts = res.subParts,
                            updatedManifestFile = res.manifestFile,
                        )
                    },
                ),
                onProgress = { progressLogs += it },
            )
        }

        assertEquals("Only initial part.aai should be re-split; s01 must abort without further futile re-split", listOf("user.tar.zst.part.aai"), resplitCalls)
        assertEquals("user.tar.zst.part.aai", ex.originPartName)
        assertEquals(40L * 1024L, ex.originOffsetBytes)
        assertEquals(58L * 1024L, ex.previousAbsoluteOriginStallOffset)
        assertEquals(58L * 1024L + 512L, ex.absoluteOriginStallOffset)
        assertTrue(progressLogs.any { it.contains("Fixed-offset stall detected across re-split") })
        val after = cpStore.loadBySlotKey(slotKey)!!.record
        assertTrue("Uploaded s00 must be preserved in checkpoint", "user.tar.zst.part.aai.s00" in after.uploadedParts)
        assertFalse("s01 must NOT be fragmented into s01.s00", after.`object`.parts.any { it.name.contains(".s01.s00") })
    }

    @Test
    fun adaptiveResplitProceedsToDepthTwoWhenSubPartStallsAtDifferentAbsoluteOffset() {
        val cpRoot = Files.createTempDirectory("cp-diff-offset").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)

        // Original 120 KiB stalls at 58 KiB -> split to 3x40 KiB;
        // s00 succeeds; s01 [40KiB..80KiB) stalls at 32 KiB -> abs = 72 KiB (delta = 14 KiB > 5% = 6 KiB tolerance!)
        // Must proceed to depth-2 split and finish upload cleanly!
        val origBytes = ByteArray(120 * 1024) { ((it * 17) % 251).toByte() }
        val p1 = File(staging, "user.tar.zst.part.aai").apply { writeBytes(origBytes) }
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar.zst",
            md5 = md5(origBytes),
            totalSize = origBytes.size.toLong(),
            parts = listOf(Chain.ObjectPart(p1.name, p1.length())),
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "s1",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.tencent.mm",
            compressionType = "ZSTD",
            entries = listOf(Chain.SnapshotEntry("msg.db", Chain.EntryType.FILE, 100, 1, 384, 1000, 1000, contentSha256 = sha256("msg"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val spool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (mSize, mSha) = cpStore.writeSpoolAndHash(spool) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
        }
        val record = SnapshotCheckpointStore.Record(
            cloudName = "dav",
            remotePath = "/remote",
            packageName = "com.tencent.mm",
            userId = 0,
            dataType = "user",
            mode = SnapshotCheckpointStore.MODE_V1,
            createdAt = 1000L,
            updatedAt = 1000L,
            expiresAt = cpStore.defaultExpiresAt(1000L),
            snapshotId = "s1",
            expectedHeadId = null,
            compressionType = "ZSTD",
            sourceDataBytes = origBytes.size.toLong(),
            displayBytes = origBytes.size.toLong(),
            `object` = obj,
            md5Text = "${obj.md5}  user.tar.zst\n",
            manifestSha256 = mSha,
            manifestSize = mSize,
        )
        cpStore.save(slotKey, record)

        val resplitCalls = mutableListOf<String>()
        val remote = FakeRemoteStore()
        remote.customUploadHandler = { localFile, remoteDir, _ ->
            when (localFile.name) {
                "user.tar.zst.part.aai" -> throw UploadRepeatedStallException(
                    remotePath = "$remoteDir/${localFile.name}",
                    stalledAtBytes = 58L * 1024L,
                    expectedBytes = localFile.length(),
                    repeatCount = 2,
                    message = "stalled at 58 KiB",
                )
                "user.tar.zst.part.aai.s01" -> throw UploadRepeatedStallException(
                    remotePath = "$remoteDir/${localFile.name}",
                    stalledAtBytes = 32L * 1024L, // abs = 72 KiB != 58 KiB -> genuine smaller per-file ceiling
                    expectedBytes = localFile.length(),
                    repeatCount = 2,
                    message = "stalled at 32 KiB",
                )
                else -> false
            }
        }
        val coordinator = SnapshotCommitCoordinator(remote, "/remote")
        val loaded = cpStore.loadBySlotKey(slotKey)!!
        val head = coordinator.commitFromCheckpoint(
            record = loaded.record,
            upload = SnapshotCommitCoordinator.UploadObject(
                `object` = loaded.record.`object`,
                partFiles = cpStore.partFilesMap(loaded),
                md5Text = loaded.record.md5Text,
            ),
            compressedManifestFile = loaded.manifestFile,
            resumeGrant = SnapshotCommitCoordinator.ResumeGrant(
                objectId = obj.objectId,
                uploadedParts = loaded.record.uploadedParts,
                md5Uploaded = loaded.record.md5Uploaded,
                onPartUploaded = { cpStore.markPartUploaded(slotKey, it) },
                onMd5Uploaded = { cpStore.markMd5Uploaded(slotKey) },
                adaptiveResplit = SnapshotCommitCoordinator.AdaptiveResplitConfig(
                    minSubPartBytes = 16L * 1024L,
                    maxSubPartBytes = 64L * 1024L,
                    alignBytes = 4L * 1024L,
                    maxResplitDepth = 2,
                    minMidStreamStallBytes = 4L * 1024L,
                ),
                onAdaptiveResplit = { oldName, targetBytes ->
                    resplitCalls += oldName
                    val res = cpStore.replacePartWithSubParts(slotKey, oldName, targetBytes)
                    SnapshotCommitCoordinator.AdaptiveResplitOutcome(
                        updatedObject = res.updatedObject,
                        updatedPartFiles = res.allPartFiles,
                        subParts = res.subParts,
                        updatedManifestFile = res.manifestFile,
                    )
                },
            ),
        )
        assertEquals("s1", head.snapshots["user"])
        assertEquals(listOf("user.tar.zst.part.aai", "user.tar.zst.part.aai.s01"), resplitCalls)
    }

    @Test
    fun validateLocalArtifactsFastModeSkipsPartMd5WhileCommitFromCheckpointThrowsCorruption() {
        val cpRoot = Files.createTempDirectory("cp-fast-validate").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.example.app", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)

        val p1Orig = "part-one-content".toByteArray()
        val p1 = File(staging, "user.tar.part.aaa").apply { writeBytes(p1Orig) }
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar",
            md5 = md5(p1Orig),
            totalSize = p1Orig.size.toLong(),
            parts = listOf(Chain.ObjectPart(p1.name, p1.length())),
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "s1",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.example.app",
            compressionType = "TAR",
            entries = listOf(Chain.SnapshotEntry("a.txt", Chain.EntryType.FILE, 10, 1, 384, 1000, 1000, contentSha256 = sha256("a"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val spool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (mSize, mSha) = cpStore.writeSpoolAndHash(spool) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
        }
        val record = SnapshotCheckpointStore.Record(
            cloudName = "dav",
            remotePath = "/remote",
            packageName = "com.example.app",
            userId = 0,
            dataType = "user",
            mode = SnapshotCheckpointStore.MODE_V1,
            createdAt = 1000L,
            updatedAt = 1000L,
            expiresAt = cpStore.defaultExpiresAt(1000L),
            snapshotId = "s1",
            expectedHeadId = null,
            compressionType = "TAR",
            sourceDataBytes = p1Orig.size.toLong(),
            displayBytes = p1Orig.size.toLong(),
            `object` = obj,
            md5Text = "${obj.md5}  user.tar\n",
            manifestSha256 = mSha,
            manifestSize = mSize,
        )
        cpStore.save(slotKey, record)

        // Same-size tampering
        val tampered = "part-one-TAMPER!".toByteArray()
        assertEquals(p1Orig.size, tampered.size)
        p1.writeBytes(tampered)

        val loaded = cpStore.loadBySlotKey(slotKey)!!
        assertTrue("Fast pre-check skips full part MD5 scan", cpStore.validateLocalArtifacts(loaded, verifyPartMd5 = false).valid)
        assertFalse("Full validateLocalArtifacts still rejects tampering", cpStore.validateLocalArtifacts(loaded).valid)

        val remote = FakeRemoteStore()
        val coordinator = SnapshotCommitCoordinator(remote, "/remote")
        assertThrows(CheckpointLocalCorruptionException::class.java) {
            coordinator.commitFromCheckpoint(
                record = loaded.record,
                upload = SnapshotCommitCoordinator.UploadObject(obj, cpStore.partFilesMap(loaded), record.md5Text, preverifiedMd5 = true),
                compressedManifestFile = loaded.manifestFile,
                resumeGrant = SnapshotCommitCoordinator.ResumeGrant(objectId = obj.objectId),
            )
        }
        assertTrue("No remote writes on local corruption", remote.ops.none { it.startsWith("upload:") || it.startsWith("write") })
    }

    @Test
    fun resumedLegacyDepthTwoCheckpointInfersLineageAndAbortsFixedOffsetStallWithoutDepthThreeSplit() {
        val cpRoot = Files.createTempDirectory("cp-resume-depth2").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)

        // Simulate user's exact phone checkpoint state (pre-persisted originStallAbsOffsets):
        // s00 (40KiB) uploaded, s01.s00 (13KiB) uploaded, s01.s01 (13KiB) pending, s01.s02 (14KiB) pending, s02 (40KiB) pending.
        val s00Bytes = ByteArray(40 * 1024) { 1 }
        val s01s00Bytes = ByteArray(13 * 1024) { 2 }
        val s01s01Bytes = ByteArray(13 * 1024) { 3 }
        val s01s02Bytes = ByteArray(14 * 1024) { 4 }
        val s02Bytes = ByteArray(40 * 1024) { 5 }
        val files = listOf(
            "user.tar.zst.part.aai.s00" to s00Bytes,
            "user.tar.zst.part.aai.s01.s00" to s01s00Bytes,
            "user.tar.zst.part.aai.s01.s01" to s01s01Bytes,
            "user.tar.zst.part.aai.s01.s02" to s01s02Bytes,
            "user.tar.zst.part.aai.s02" to s02Bytes,
        ).map { (name, bytes) -> File(staging, name).apply { writeBytes(bytes) } to bytes }

        val combined = ByteArrayOutputStream().apply { files.forEach { write(it.second) } }.toByteArray()
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar.zst",
            md5 = md5(combined),
            totalSize = combined.size.toLong(),
            parts = files.map { (f, _) -> Chain.ObjectPart(f.name, f.length()) },
        )
        val lineage = SnapshotCommitCoordinator.inferPartLineage(obj.archiveName, obj.parts)
        assertEquals(1, lineage.partDepths["user.tar.zst.part.aai.s00"])
        assertEquals(2, lineage.partDepths["user.tar.zst.part.aai.s01.s01"])
        assertEquals("user.tar.zst.part.aai", lineage.partOrigins["user.tar.zst.part.aai.s01.s01"])
        assertEquals((40L + 13L) * 1024L, lineage.partOriginOffsets["user.tar.zst.part.aai.s01.s01"])
        assertEquals(120L * 1024L, lineage.originPartSizes["user.tar.zst.part.aai"])

        val manifest = Chain.SnapshotManifest(
            snapshotId = "s1",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.tencent.mm",
            compressionType = "ZSTD",
            entries = listOf(Chain.SnapshotEntry("msg.db", Chain.EntryType.FILE, 100, 1, 384, 1000, 1000, contentSha256 = sha256("msg"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val spool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (mSize, mSha) = cpStore.writeSpoolAndHash(spool) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
        }
        val record = SnapshotCheckpointStore.Record(
            cloudName = "dav",
            remotePath = "/remote",
            packageName = "com.tencent.mm",
            userId = 0,
            dataType = "user",
            mode = SnapshotCheckpointStore.MODE_V1,
            createdAt = 1000L,
            updatedAt = 1000L,
            expiresAt = cpStore.defaultExpiresAt(1000L),
            snapshotId = "s1",
            expectedHeadId = null,
            compressionType = "ZSTD",
            sourceDataBytes = combined.size.toLong(),
            displayBytes = combined.size.toLong(),
            `object` = obj,
            md5Text = "${obj.md5}  user.tar.zst\n",
            manifestSha256 = mSha,
            manifestSize = mSize,
            uploadedParts = setOf("user.tar.zst.part.aai.s00", "user.tar.zst.part.aai.s01.s00"),
            originStallAbsOffsets = null, // older checkpoint JSON without this field
        )
        cpStore.save(slotKey, record)

        val remote = FakeRemoteStore()
        // Pre-populate already uploaded parts on remote
        remote.mkdirsStrict("/remote/objects/s1_base")
        remote.uploadNewFileStrict(File(staging, "user.tar.zst.part.aai.s00"), "/remote/objects/s1_base")
        remote.uploadNewFileStrict(File(staging, "user.tar.zst.part.aai.s01.s00"), "/remote/objects/s1_base")

        var seenAbortFlag = false
        var seenMinStallBytes = -1L
        val resplitCalls = mutableListOf<String>()
        remote.customUploadHandler = { localFile, remoteDir, options ->
            if (localFile.name == "user.tar.zst.part.aai.s01.s01") {
                seenAbortFlag = options.abortOnRepeatedSameOffsetStall
                seenMinStallBytes = options.minMidStreamStallBytes
                throw UploadRepeatedStallException(
                    remotePath = "$remoteDir/${localFile.name}",
                    stalledAtBytes = 5L * 1024L, // abs = 53KiB + 5KiB = 58KiB
                    expectedBytes = localFile.length(),
                    repeatCount = 2,
                    message = "stalled at 5 KiB",
                )
            }
            false
        }

        val coordinator = SnapshotCommitCoordinator(remote, "/remote")
        val loaded = cpStore.loadBySlotKey(slotKey)!!
        val ex = assertThrows(UploadFixedOffsetStallException::class.java) {
            coordinator.commitFromCheckpoint(
                record = loaded.record,
                upload = SnapshotCommitCoordinator.UploadObject(loaded.record.`object`, cpStore.partFilesMap(loaded), loaded.record.md5Text),
                compressedManifestFile = loaded.manifestFile,
                resumeGrant = SnapshotCommitCoordinator.ResumeGrant(
                    objectId = obj.objectId,
                    uploadedParts = loaded.record.uploadedParts,
                    md5Uploaded = loaded.record.md5Uploaded,
                    onPartUploaded = { cpStore.markPartUploaded(slotKey, it) },
                    onMd5Uploaded = { cpStore.markMd5Uploaded(slotKey) },
                    adaptiveResplit = SnapshotCommitCoordinator.AdaptiveResplitConfig(
                        minSubPartBytes = 16L * 1024L, // > 13 KiB s01.s01 size!
                        maxSubPartBytes = 64L * 1024L,
                        alignBytes = 4L * 1024L,
                        maxResplitDepth = 2,
                        minMidStreamStallBytes = 4L * 1024L,
                    ),
                    onAdaptiveResplit = { oldName, targetBytes ->
                        resplitCalls += oldName
                        val res = cpStore.replacePartWithSubParts(slotKey, oldName, targetBytes)
                        SnapshotCommitCoordinator.AdaptiveResplitOutcome(res.updatedObject, res.allPartFiles, res.subParts, res.manifestFile)
                    },
                    initialOriginStallAbsOffsets = loaded.record.originStallAbsOffsets.orEmpty(),
                    onOriginStallRecorded = { origin, abs -> cpStore.recordOriginStallOffset(slotKey, origin, abs) },
                ),
            )
        }

        assertTrue("abortOnRepeatedSameOffsetStall must stay enabled for depth-2 resumed sub-part", seenAbortFlag)
        assertTrue("effectiveMinMidStreamStallBytes must scale down for small sub-parts", seenMinStallBytes <= (13L * 1024L) / 8L)
        assertTrue("Must NOT re-split depth-2 sub-part further", resplitCalls.isEmpty())
        assertEquals("user.tar.zst.part.aai", ex.originPartName)
        assertEquals(53L * 1024L, ex.originOffsetBytes)
        assertEquals(58L * 1024L, ex.absoluteOriginStallOffset)
        val persisted = cpStore.loadBySlotKey(slotKey)!!.record
        assertEquals(58L * 1024L, persisted.originStallAbsOffsets?.get("user.tar.zst.part.aai"))
    }

    @Test
    fun fixedOffsetStallPersistsAcrossProcessRestartAfterDepthOneResplit() {
        val cpRoot = Files.createTempDirectory("cp-cross-restart-fixed").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)

        val origBytes = ByteArray(120 * 1024) { ((it * 29) % 251).toByte() }
        val p1 = File(staging, "user.tar.zst.part.aai").apply { writeBytes(origBytes) }
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar.zst",
            md5 = md5(origBytes),
            totalSize = origBytes.size.toLong(),
            parts = listOf(Chain.ObjectPart(p1.name, p1.length())),
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "s1",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.tencent.mm",
            compressionType = "ZSTD",
            entries = listOf(Chain.SnapshotEntry("msg.db", Chain.EntryType.FILE, 100, 1, 384, 1000, 1000, contentSha256 = sha256("msg"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val spool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (mSize, mSha) = cpStore.writeSpoolAndHash(spool) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
        }
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "dav",
                remotePath = "/remote",
                packageName = "com.tencent.mm",
                userId = 0,
                dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V1,
                createdAt = 1000L,
                updatedAt = 1000L,
                expiresAt = cpStore.defaultExpiresAt(1000L),
                snapshotId = "s1",
                expectedHeadId = null,
                compressionType = "ZSTD",
                sourceDataBytes = origBytes.size.toLong(),
                displayBytes = origBytes.size.toLong(),
                `object` = obj,
                md5Text = "${obj.md5}  user.tar.zst\n",
                manifestSha256 = mSha,
                manifestSize = mSize,
            ),
        )

        val remote = FakeRemoteStore()
        val resplitConfig = SnapshotCommitCoordinator.AdaptiveResplitConfig(
            minSubPartBytes = 16L * 1024L,
            maxSubPartBytes = 64L * 1024L,
            alignBytes = 4L * 1024L,
            maxResplitDepth = 2,
            minMidStreamStallBytes = 4L * 1024L,
        )

        // Run 1: part.aai stalls at 58 KiB -> splits to 3x40 KiB, persists originStallAbsOffsets, s00 uploads, process crashes on s01!
        remote.customUploadHandler = { localFile, remoteDir, _ ->
            when (localFile.name) {
                "user.tar.zst.part.aai" -> throw UploadRepeatedStallException("$remoteDir/${localFile.name}", 58L * 1024L, localFile.length(), 2, "stall 58KiB")
                "user.tar.zst.part.aai.s01" -> throw IOException("simulated app kill before s01 stall")
                else -> false
            }
        }
        val loaded1 = cpStore.loadBySlotKey(slotKey)!!
        assertThrows(IOException::class.java) {
            SnapshotCommitCoordinator(remote, "/remote").commitFromCheckpoint(
                record = loaded1.record,
                upload = SnapshotCommitCoordinator.UploadObject(loaded1.record.`object`, cpStore.partFilesMap(loaded1), loaded1.record.md5Text),
                compressedManifestFile = loaded1.manifestFile,
                resumeGrant = SnapshotCommitCoordinator.ResumeGrant(
                    objectId = obj.objectId,
                    uploadedParts = loaded1.record.uploadedParts,
                    onPartUploaded = { cpStore.markPartUploaded(slotKey, it) },
                    adaptiveResplit = resplitConfig,
                    onAdaptiveResplit = { oldName, targetBytes ->
                        val res = cpStore.replacePartWithSubParts(slotKey, oldName, targetBytes)
                        SnapshotCommitCoordinator.AdaptiveResplitOutcome(res.updatedObject, res.allPartFiles, res.subParts, res.manifestFile)
                    },
                    initialOriginStallAbsOffsets = loaded1.record.originStallAbsOffsets.orEmpty(),
                    onOriginStallRecorded = { origin, abs -> cpStore.recordOriginStallOffset(slotKey, origin, abs) },
                ),
            )
        }
        val midRecord = cpStore.loadBySlotKey(slotKey)!!.record
        assertEquals(58L * 1024L, midRecord.originStallAbsOffsets?.get("user.tar.zst.part.aai"))

        // Run 2 (fresh coordinator after restart): s01 stalls at 18.5 KiB (abs 58.5 KiB) -> MUST detect fixed-offset immediately without re-splitting s01!
        val run2ResplitCalls = mutableListOf<String>()
        remote.customUploadHandler = { localFile, remoteDir, _ ->
            if (localFile.name == "user.tar.zst.part.aai.s01") {
                throw UploadRepeatedStallException("$remoteDir/${localFile.name}", 18L * 1024L + 512L, localFile.length(), 2, "stall 18.5KiB")
            }
            false
        }
        val loaded2 = cpStore.loadBySlotKey(slotKey)!!
        val ex = assertThrows(UploadFixedOffsetStallException::class.java) {
            SnapshotCommitCoordinator(remote, "/remote").commitFromCheckpoint(
                record = loaded2.record,
                upload = SnapshotCommitCoordinator.UploadObject(loaded2.record.`object`, cpStore.partFilesMap(loaded2), loaded2.record.md5Text),
                compressedManifestFile = loaded2.manifestFile,
                resumeGrant = SnapshotCommitCoordinator.ResumeGrant(
                    objectId = obj.objectId,
                    uploadedParts = loaded2.record.uploadedParts,
                    onPartUploaded = { cpStore.markPartUploaded(slotKey, it) },
                    adaptiveResplit = resplitConfig,
                    onAdaptiveResplit = { oldName, targetBytes ->
                        run2ResplitCalls += oldName
                        val res = cpStore.replacePartWithSubParts(slotKey, oldName, targetBytes)
                        SnapshotCommitCoordinator.AdaptiveResplitOutcome(res.updatedObject, res.allPartFiles, res.subParts, res.manifestFile)
                    },
                    initialOriginStallAbsOffsets = loaded2.record.originStallAbsOffsets.orEmpty(),
                    onOriginStallRecorded = { origin, abs -> cpStore.recordOriginStallOffset(slotKey, origin, abs) },
                ),
            )
        }
        assertTrue("Run 2 must NOT re-split s01 after cross-restart fixed-offset match", run2ResplitCalls.isEmpty())
        assertEquals(58L * 1024L, ex.previousAbsoluteOriginStallOffset)
        assertEquals(58L * 1024L + 512L, ex.absoluteOriginStallOffset)
    }

    @Test
    fun commitFromCheckpointThrowsCorruptionWhenManifestOrLocalPartMissing() {
        val cpRoot = Files.createTempDirectory("cp-corrupt-missing").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.example.app", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)

        val p1Orig = "part-one-content".toByteArray()
        val p1 = File(staging, "user.tar.part.aaa").apply { writeBytes(p1Orig) }
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar",
            md5 = md5(p1Orig),
            totalSize = p1Orig.size.toLong(),
            parts = listOf(Chain.ObjectPart(p1.name, p1.length())),
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "s1",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.example.app",
            compressionType = "TAR",
            entries = listOf(Chain.SnapshotEntry("a.txt", Chain.EntryType.FILE, 10, 1, 384, 1000, 1000, contentSha256 = sha256("a"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val spool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (mSize, mSha) = cpStore.writeSpoolAndHash(spool) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
        }
        val record = SnapshotCheckpointStore.Record(
            cloudName = "dav",
            remotePath = "/remote",
            packageName = "com.example.app",
            userId = 0,
            dataType = "user",
            mode = SnapshotCheckpointStore.MODE_V1,
            createdAt = 1000L,
            updatedAt = 1000L,
            expiresAt = cpStore.defaultExpiresAt(1000L),
            snapshotId = "s1",
            expectedHeadId = null,
            compressionType = "TAR",
            sourceDataBytes = p1Orig.size.toLong(),
            displayBytes = p1Orig.size.toLong(),
            `object` = obj,
            md5Text = "${obj.md5}  user.tar\n",
            manifestSha256 = mSha,
            manifestSize = mSize,
        )
        cpStore.save(slotKey, record)

        val remote = FakeRemoteStore()
        val coordinator = SnapshotCommitCoordinator(remote, "/remote")
        val loaded = cpStore.loadBySlotKey(slotKey)!!

        // Missing local part -> CheckpointLocalCorruptionException
        assertTrue(p1.delete())
        assertThrows(CheckpointLocalCorruptionException::class.java) {
            coordinator.commitFromCheckpoint(
                record = loaded.record,
                upload = SnapshotCommitCoordinator.UploadObject(obj, mapOf(p1.name to p1), record.md5Text),
                compressedManifestFile = loaded.manifestFile,
                resumeGrant = SnapshotCommitCoordinator.ResumeGrant(objectId = obj.objectId),
            )
        }

        // Restore part, delete manifest spool -> CheckpointLocalCorruptionException
        p1.writeBytes(p1Orig)
        assertTrue(spool.delete())
        assertThrows(CheckpointLocalCorruptionException::class.java) {
            coordinator.commitFromCheckpoint(
                record = loaded.record,
                upload = SnapshotCommitCoordinator.UploadObject(obj, mapOf(p1.name to p1), record.md5Text),
                compressedManifestFile = loaded.manifestFile,
                resumeGrant = SnapshotCommitCoordinator.ResumeGrant(objectId = obj.objectId),
            )
        }
    }

    @Test
    fun replacePartWithSubPartsUsesAsciiDigitsUnderNonAsciiLocaleAndEnforcesMaxSubParts() {
        val prevLocale = Locale.getDefault()
        try {
            Locale.setDefault(Locale("ar", "EG"))
            val cpRoot = Files.createTempDirectory("cp-locale-resplit").toFile().apply { deleteOnExit() }
            val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
            val slotKey = cpStore.slotKey("dav", "/remote", "com.example.app", 0, "user")
            val staging = cpStore.prepareFreshSlot(slotKey)

            val p1Bytes = ByteArray(1024) { (it % 251).toByte() }
            val p1 = File(staging, "user.tar.zst.part.aai").apply { writeBytes(p1Bytes) }
            val obj = Chain.SnapshotObject(
                objectId = "s1_base",
                archiveName = "user.tar.zst",
                md5 = md5(p1Bytes),
                totalSize = p1Bytes.size.toLong(),
                parts = listOf(Chain.ObjectPart(p1.name, p1.length())),
            )
            val manifest = Chain.SnapshotManifest(
                snapshotId = "s1",
                dataType = "user",
                createdAt = 1000L,
                archivePrefix = "com.example.app",
                compressionType = "ZSTD",
                entries = listOf(Chain.SnapshotEntry("a.txt", Chain.EntryType.FILE, 10, 1, 384, 1000, 1000, contentSha256 = sha256("a"))),
                base = obj,
                ancestorIds = emptyList(),
            )
            val spool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
            val (mSize, mSha) = cpStore.writeSpoolAndHash(spool) { out ->
                ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
            }
            cpStore.save(
                slotKey,
                SnapshotCheckpointStore.Record(
                    cloudName = "dav",
                    remotePath = "/remote",
                    packageName = "com.example.app",
                    userId = 0,
                    dataType = "user",
                    mode = SnapshotCheckpointStore.MODE_V1,
                    createdAt = 1000L,
                    updatedAt = 1000L,
                    expiresAt = cpStore.defaultExpiresAt(1000L),
                    snapshotId = "s1",
                    expectedHeadId = null,
                    compressionType = "ZSTD",
                    sourceDataBytes = p1Bytes.size.toLong(),
                    displayBytes = p1Bytes.size.toLong(),
                    `object` = obj,
                    md5Text = "${obj.md5}  user.tar.zst\n",
                    manifestSha256 = mSha,
                    manifestSize = mSize,
                ),
            )

            // Excessive subCount (> 99) must be rejected before writing files
            assertThrows(IllegalArgumentException::class.java) {
                cpStore.replacePartWithSubParts(slotKey, p1.name, targetSubPartBytes = 4L)
            }

            // Re-split under Arabic locale must still emit ASCII ".s00" / ".s01"
            val result = cpStore.replacePartWithSubParts(slotKey, p1.name, targetSubPartBytes = 512L)
            assertEquals(listOf("user.tar.zst.part.aai.s00", "user.tar.zst.part.aai.s01"), result.subParts.map { it.name })
            val lineage = SnapshotCommitCoordinator.inferPartLineage("user.tar.zst", result.updatedObject.parts)
            assertEquals(1, lineage.partDepths["user.tar.zst.part.aai.s00"])
            assertEquals("user.tar.zst.part.aai", lineage.partOrigins["user.tar.zst.part.aai.s01"])
            assertEquals(512L, lineage.partOriginOffsets["user.tar.zst.part.aai.s01"])
        } finally {
            Locale.setDefault(prevLocale)
        }
    }

    @Test
    fun commitAdvanceFromCheckpointRethrowsInterruptedIoWithoutMarkingLocalCorruption() {
        val cpRoot = Files.createTempDirectory("r2-v2-interrupt").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val remote = FakeRemoteStore()
        val legacy = SnapshotCommitCoordinator(remote, "/remote")
        val logicalStore = PackageLogicalSnapshotStore(remote, "/remote")

        val seedDir = Files.createTempDirectory("r2-v2-int-seed").toFile().apply { deleteOnExit() }
        val f0 = File(seedDir, "old.tar").apply { writeText("old") }
        val obj0 = Chain.SnapshotObject("old", "old.tar", md5(f0.readBytes()), f0.length(), listOf(Chain.ObjectPart("old.tar", f0.length())))
        val entry0 = Chain.SnapshotEntry("a.txt", Chain.EntryType.FILE, 3, 1, 384, 1000, 1000, contentSha256 = sha256("old"), dev = 1, inode = 1)
        val baseV1 = Chain.SnapshotManifest(
            snapshotId = "s0", dataType = "user", createdAt = 1000L, archivePrefix = "com.app",
            compressionType = "TAR", entries = listOf(entry0), base = obj0, ancestorIds = emptyList(),
        )
        legacy.commit(baseV1, mapOf("old" to SnapshotCommitCoordinator.UploadObject(obj0, mapOf("old.tar" to f0), "${obj0.md5}\n")))
        val r0Build = Logical.flatten(baseV1, "r0") { null }
        r0Build.manifest.catalogs.forEach { ref ->
            remote.writeNewTextStrict(logicalStore.catalogPath(ref), Logical.serializeCatalog(r0Build.memberCatalogs.getValue(ref.objectId)))
        }
        val r0Text = Logical.serializeManifest(r0Build.manifest)
        remote.writeNewTextStrict(logicalStore.representationPath("r0"), r0Text)
        remote.writeNewTextStrict(logicalStore.checksumPath("r0"), PackageLogicalSnapshotStore.checksumText(PackageLogicalSnapshotStore.sha256(r0Text), "r0"))
        remote.replaceTextStrict(legacy.headPath(), Chain.serializeHead(Chain.SnapshotHead(2, mapOf("user" to "s0"), mapOf("user" to "r0"))))

        val slotKey = cpStore.slotKey("cloudA", "/remote", "com.app", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        val p1Bytes = "new-part-1-aaaa".toByteArray()
        val p1 = File(staging, "new.tar").apply { writeBytes(p1Bytes) }
        val obj1 = Chain.SnapshotObject("s1_delta", "new.tar", md5(p1Bytes), p1Bytes.size.toLong(), listOf(Chain.ObjectPart(p1.name, p1.length())))
        val entry1 = Chain.SnapshotEntry("a.txt", Chain.EntryType.FILE, 3, 2, 384, 1000, 1000, contentSha256 = sha256("new"), dev = 1, inode = 2)
        val catalog1 = Logical.MemberCatalog(
            objectId = obj1.objectId,
            members = listOf(SnapshotTar.Member("a.txt", 3, entry1.contentSha256!!, null)),
        )
        val build1 = Logical.advance(r0Build.manifest, listOf(entry1), "s1", "r1", 2000L, obj1, catalog1)
        val manifestSpool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (mSize, mSha) = cpStore.writeSpoolAndHash(manifestSpool) { out ->
            out.bufferedWriter(Charsets.UTF_8).use { Logical.writeManifest(build1.manifest, it) }
        }
        val catRef = build1.manifest.catalogs.single { it.objectId == obj1.objectId }
        val catSpool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.CATALOG_SPOOL_NAME)
        cpStore.writeSpoolAndHash(catSpool) { out ->
            out.write(Logical.serializeCatalog(catalog1).toByteArray(Charsets.UTF_8))
        }
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "cloudA",
                remotePath = "/remote",
                packageName = "com.app",
                userId = 0,
                dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V2,
                createdAt = 2000L,
                updatedAt = 2000L,
                expiresAt = cpStore.defaultExpiresAt(2000L),
                snapshotId = "s1",
                representationId = "r1",
                expectedHeadId = "s0",
                expectedRepresentationId = "r0",
                compressionType = "TAR",
                sourceDataBytes = 3L,
                displayBytes = build1.manifest.objects.sumOf { it.totalSize },
                `object` = obj1,
                md5Text = "${obj1.md5}  new.tar\n",
                manifestSha256 = mSha,
                manifestSize = mSize,
                manifestChecksumText = PackageLogicalSnapshotStore.checksumText(mSha, "r1"),
                catalogSpoolName = SnapshotCheckpointStore.CATALOG_SPOOL_NAME,
                catalogRef = catRef,
            ),
        )

        val loaded = cpStore.loadBySlotKey(slotKey)!!
        try {
            Thread.currentThread().interrupt()
            val thrown = assertThrows(InterruptedIOException::class.java) {
                logicalStore.commitAdvanceFromCheckpoint(
                    record = loaded.record,
                    upload = SnapshotCommitCoordinator.UploadObject(obj1, cpStore.partFilesMap(loaded), loaded.record.md5Text),
                    representationFile = loaded.manifestFile,
                    catalogFile = loaded.catalogFile,
                    resumeGrant = SnapshotCommitCoordinator.ResumeGrant(objectId = obj1.objectId),
                )
            }
            assertFalse("InterruptedIOException must NOT be wrapped as CheckpointLocalCorruptionException", thrown is CheckpointLocalCorruptionException)
        } finally {
            Thread.interrupted() // clear interrupt flag for subsequent tests
        }
    }

    @Test
    fun proactiveResplitToMinSubPartSizeDoesNotFalseTriggerFixedOffsetStallWithoutParentStall() {
        val cpRoot = Files.createTempDirectory("cp-proactive-min").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.example.app", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)

        val partBytes = { seed: Int -> ByteArray(32 * 1024) { ((it + seed) % 251).toByte() } }
        val b1 = partBytes(1)
        val b2 = partBytes(2)
        val b3 = partBytes(3)
        val f1 = File(staging, "user.tar.zst.part.aaa").apply { writeBytes(b1) }
        val f2 = File(staging, "user.tar.zst.part.aab").apply { writeBytes(b2) }
        val f3 = File(staging, "user.tar.zst.part.aac").apply { writeBytes(b3) }
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar.zst",
            md5 = md5(b1, b2, b3),
            totalSize = (b1.size + b2.size + b3.size).toLong(),
            parts = listOf(
                Chain.ObjectPart(f1.name, f1.length()),
                Chain.ObjectPart(f2.name, f2.length()),
                Chain.ObjectPart(f3.name, f3.length()),
            ),
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "s1",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.example.app",
            compressionType = "ZSTD",
            entries = listOf(Chain.SnapshotEntry("a.txt", Chain.EntryType.FILE, 10, 1, 384, 1000, 1000, contentSha256 = sha256("a"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val spool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (mSize, mSha) = cpStore.writeSpoolAndHash(spool) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
        }
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "dav",
                remotePath = "/remote",
                packageName = "com.example.app",
                userId = 0,
                dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V1,
                createdAt = 1000L,
                updatedAt = 1000L,
                expiresAt = cpStore.defaultExpiresAt(1000L),
                snapshotId = "s1",
                expectedHeadId = null,
                compressionType = "ZSTD",
                sourceDataBytes = obj.totalSize,
                displayBytes = obj.totalSize,
                `object` = obj,
                md5Text = "${obj.md5}  user.tar.zst\n",
                manifestSha256 = mSha,
                manifestSize = mSize,
            ),
        )

        val remote = FakeRemoteStore()
        var aacS00AbortFlag: Boolean? = null
        remote.customUploadHandler = { localFile, remoteDir, options ->
            when (localFile.name) {
                "user.tar.zst.part.aaa", "user.tar.zst.part.aab" ->
                    throw UploadRepeatedStallException("$remoteDir/${localFile.name}", 20L * 1024L, localFile.length(), 2, "parent stall")
                "user.tar.zst.part.aac.s00" -> {
                    aacS00AbortFlag = options.abortOnRepeatedSameOffsetStall
                    throw UploadRepeatedStallException("$remoteDir/${localFile.name}", 8L * 1024L, localFile.length(), 2, "proactive child stall")
                }
                else -> false
            }
        }

        val resplitConfig = SnapshotCommitCoordinator.AdaptiveResplitConfig(
            minSubPartBytes = 16L * 1024L,
            maxSubPartBytes = 24L * 1024L,
            alignBytes = 4L * 1024L,
            maxResplitDepth = 2,
            minMidStreamStallBytes = 4L * 1024L,
            sessionLearnThreshold = 2,
        )
        val loaded = cpStore.loadBySlotKey(slotKey)!!
        val ex = assertThrows(UploadRepeatedStallException::class.java) {
            SnapshotCommitCoordinator(remote, "/remote").commitFromCheckpoint(
                record = loaded.record,
                upload = SnapshotCommitCoordinator.UploadObject(loaded.record.`object`, cpStore.partFilesMap(loaded), loaded.record.md5Text),
                compressedManifestFile = loaded.manifestFile,
                resumeGrant = SnapshotCommitCoordinator.ResumeGrant(
                    objectId = obj.objectId,
                    uploadedParts = loaded.record.uploadedParts,
                    onPartUploaded = { cpStore.markPartUploaded(slotKey, it) },
                    adaptiveResplit = resplitConfig,
                    onAdaptiveResplit = { oldName, targetBytes ->
                        val res = cpStore.replacePartWithSubParts(slotKey, oldName, targetBytes)
                        SnapshotCommitCoordinator.AdaptiveResplitOutcome(res.updatedObject, res.allPartFiles, res.subParts, res.manifestFile)
                    },
                    onOriginStallRecorded = { origin, abs -> cpStore.recordOriginStallOffset(slotKey, origin, abs) },
                ),
            )
        }
        assertEquals("Proactively split fresh origin at minSubPartBytes must keep normal retries", false, aacS00AbortFlag)
        assertFalse("Fresh proactively-split origin must NOT throw UploadFixedOffsetStallException without prior parent stall", ex is UploadFixedOffsetStallException)
    }

    @Test
    fun replacePartWithSubPartsUsesGenerationManifestSpoolAndCleansUpOldSpoolAfterCommit() {
        val cpRoot = Files.createTempDirectory("cp-gen-spool").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)

        val origBytes = ByteArray(120 * 1024) { ((it * 13) % 251).toByte() }
        val p1 = File(staging, "user.tar.zst.part.aai").apply { writeBytes(origBytes) }
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar.zst",
            md5 = md5(origBytes),
            totalSize = origBytes.size.toLong(),
            parts = listOf(Chain.ObjectPart(p1.name, p1.length())),
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "s1",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.tencent.mm",
            compressionType = "ZSTD",
            entries = listOf(Chain.SnapshotEntry("msg.db", Chain.EntryType.FILE, 100, 1, 384, 1000, 1000, contentSha256 = sha256("msg"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val initialSpool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (mSize, mSha) = cpStore.writeSpoolAndHash(initialSpool) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
        }
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "dav",
                remotePath = "/remote",
                packageName = "com.tencent.mm",
                userId = 0,
                dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V1,
                createdAt = 1000L,
                updatedAt = 1000L,
                expiresAt = cpStore.defaultExpiresAt(1000L),
                snapshotId = "s1",
                expectedHeadId = null,
                compressionType = "ZSTD",
                sourceDataBytes = origBytes.size.toLong(),
                displayBytes = origBytes.size.toLong(),
                `object` = obj,
                md5Text = "${obj.md5}  user.tar.zst\n",
                manifestSha256 = mSha,
                manifestSize = mSize,
            ),
        )

        val res = cpStore.replacePartWithSubParts(slotKey, p1.name, targetSubPartBytes = 40L * 1024L, minFreeMarginBytes = 0L)
        assertNotEquals(
            "Rewritten manifest must use a new generation spool filename rather than overwriting manifest.spool in place",
            SnapshotCheckpointStore.MANIFEST_SPOOL_NAME,
            res.updatedRecord.manifestSpoolName,
        )
        assertTrue("New generation manifest spool must exist", res.manifestFile.isFile)
        assertFalse("Superseded initial manifest.spool must be cleaned up after checkpoint commit", initialSpool.exists())
        val reloaded = cpStore.loadBySlotKey(slotKey)!!
        assertEquals(res.manifestFile.name, reloaded.manifestFile.name)
        assertTrue("Reloaded checkpoint must pass full validation", cpStore.validateLocalArtifacts(reloaded).valid)

        // Rollback proof: if save(checkpoint.json) fails after writing the new generation manifest spool,
        // the previously committed manifest spool, parts, and checkpoint.json MUST stay 100% intact and valid.
        val blockSaveTmp = File(cpStore.slotDir(slotKey), "${SnapshotCheckpointStore.METADATA_FILE_NAME}.tmp")
        assertTrue(blockSaveTmp.mkdir())
        try {
            val secondPart = reloaded.record.`object`.parts.first()
            assertThrows(IOException::class.java) {
                cpStore.replacePartWithSubParts(slotKey, secondPart.name, targetSubPartBytes = 20L * 1024L, minFreeMarginBytes = 0L)
            }
            val afterFailedSave = cpStore.loadBySlotKey(slotKey)!!
            assertEquals("Original generation manifest spool name must stay intact", res.manifestFile.name, afterFailedSave.manifestFile.name)
            assertTrue("Original generation manifest spool file must stay intact", res.manifestFile.isFile)
            assertTrue("Checkpoint must remain 100% valid after failed save rollback", cpStore.validateLocalArtifacts(afterFailedSave).valid)
            val spoolFiles = cpStore.slotDir(slotKey).listFiles()?.filter { it.name.endsWith(".spool") }.orEmpty()
            assertEquals("Orphan generation spool must be cleaned up on save failure", 1, spoolFiles.size)
        } finally {
            blockSaveTmp.deleteRecursively()
        }
    }

    @Test
    fun loadBySlotKeyAndPurgeExpiredSafelyRejectTruncatedJsonWithoutNpe() {
        val cpRoot = Files.createTempDirectory("cp-truncated-json").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        cpStore.prepareFreshSlot(slotKey)

        // Valid JSON matching schemaVersion=1 but missing Kotlin non-null fields (Gson leaves them null)
        cpStore.metadataFile(slotKey).writeText("""{"schemaVersion":1}""", Charsets.UTF_8)

        assertNull("loadBySlotKey must return null instead of returning a half-null Record", cpStore.loadBySlotKey(slotKey))
        assertTrue("listAll must not throw NPE on malformed checkpoint JSON", cpStore.listAll().isEmpty())
        assertEquals(listOf(slotKey), cpStore.findExpiredSlotKeys())
        assertEquals(1, cpStore.purgeExpired())
        assertTrue("Corrupt checkpoint slot must be purged", !cpStore.slotDir(slotKey).exists())
    }

    @Test
    fun isValidRecordRejectsCorruptNestedFieldsAndDefaultsMissingManifestSpoolName() {
        val cpRoot = Files.createTempDirectory("cp-nested-valid").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })

        // 1. Corrupt nested catalogRef {} must be rejected safely (not cause NPE later)
        val badCatSlot = cpStore.slotKey("dav", "/remote", "com.example.badcat", 0, "user")
        cpStore.prepareFreshSlot(badCatSlot)
        cpStore.metadataFile(badCatSlot).writeText(
            """{"schemaVersion":1,"checkpointId":"c1","cloudName":"dav","remotePath":"/remote","packageName":"com.example.badcat","userId":0,"dataType":"user","mode":"v2","createdAt":1,"updatedAt":1,"expiresAt":999999,"snapshotId":"s1","compressionType":"ZSTD","sourceDataBytes":1,"displayBytes":1,"object":{"objectId":"o1","archiveName":"user.tar.zst","md5":"d41d8cd98f00b204e9800998ecf8427e","totalSize":1,"parts":[{"name":"user.tar.zst.part.aaa","size":1}]},"md5Text":"d41d8cd98f00b204e9800998ecf8427e  user.tar.zst\n","manifestSha256":"abc","manifestSize":1,"uploadedParts":[],"catalogRef":{}}""",
            Charsets.UTF_8,
        )
        assertNull("Corrupt empty catalogRef must be rejected", cpStore.loadBySlotKey(badCatSlot))
        assertTrue(badCatSlot in cpStore.findExpiredSlotKeys())

        // 2. Null element inside uploadedParts must be rejected
        val badPartsSlot = cpStore.slotKey("dav", "/remote", "com.example.badparts", 0, "user")
        cpStore.prepareFreshSlot(badPartsSlot)
        cpStore.metadataFile(badPartsSlot).writeText(
            """{"schemaVersion":1,"checkpointId":"c2","cloudName":"dav","remotePath":"/remote","packageName":"com.example.badparts","userId":0,"dataType":"user","mode":"v1","createdAt":1,"updatedAt":1,"expiresAt":999999,"snapshotId":"s1","compressionType":"ZSTD","sourceDataBytes":1,"displayBytes":1,"object":{"objectId":"o1","archiveName":"user.tar.zst","md5":"d41d8cd98f00b204e9800998ecf8427e","totalSize":1,"parts":[{"name":"user.tar.zst.part.aaa","size":1}]},"md5Text":"d41d8cd98f00b204e9800998ecf8427e  user.tar.zst\n","manifestSha256":"abc","manifestSize":1,"uploadedParts":[null]}""",
            Charsets.UTF_8,
        )
        assertNull("Null element in uploadedParts must be rejected", cpStore.loadBySlotKey(badPartsSlot))

        // 3. Omitted manifestSpoolName must safely default to manifest.spool instead of losing checkpoint
        val legacySlot = cpStore.slotKey("dav", "/remote", "com.example.legacy", 0, "user")
        cpStore.prepareFreshSlot(legacySlot)
        cpStore.metadataFile(legacySlot).writeText(
            """{"schemaVersion":1,"checkpointId":"c3","cloudName":"dav","remotePath":"/remote","packageName":"com.example.legacy","userId":0,"dataType":"user","mode":"v1","createdAt":1,"updatedAt":1,"expiresAt":999999,"snapshotId":"s1","compressionType":"ZSTD","sourceDataBytes":1,"displayBytes":1,"object":{"objectId":"o1","archiveName":"user.tar.zst","md5":"d41d8cd98f00b204e9800998ecf8427e","totalSize":1,"parts":[{"name":"user.tar.zst.part.aaa","size":1}]},"md5Text":"d41d8cd98f00b204e9800998ecf8427e  user.tar.zst\n","manifestSha256":"abc","manifestSize":1,"uploadedParts":[]}""",
            Charsets.UTF_8,
        )
        val loadedLegacy = cpStore.loadBySlotKey(legacySlot)
        assertNotNull("Checkpoint omitting manifestSpoolName should default cleanly", loadedLegacy)
        assertEquals(SnapshotCheckpointStore.MANIFEST_SPOOL_NAME, loadedLegacy!!.record.manifestSpoolName)
        assertEquals(SnapshotCheckpointStore.MANIFEST_SPOOL_NAME, loadedLegacy.manifestFile.name)
    }

    @Test
    fun fixedOffsetDetectionLowersMidStreamFloorToAvoidStartOfSubPartBlindSpot() {
        val cpRoot = Files.createTempDirectory("cp-subpart-blindspot").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)

        // Simulate a 4 MiB part split into 2 x 2 MiB where parent stalled at 2 MiB + 512 KiB (only 512 KiB into s01).
        // With minMidStreamStallBytes = 32 MiB and part.size / 8 = 256 KiB (or 44 MiB on real 357 MiB sub-part),
        // shouldDetectFixedOffsetStall must cap effectiveMinMidStreamStallBytes at <= 256 KiB.
        val s00Bytes = ByteArray(2 * 1024 * 1024) { 1 }
        val s01Bytes = ByteArray(2 * 1024 * 1024) { 2 }
        val f0 = File(staging, "user.tar.zst.part.aai.s00").apply { writeBytes(s00Bytes) }
        val f1 = File(staging, "user.tar.zst.part.aai.s01").apply { writeBytes(s01Bytes) }
        val combined = ByteArrayOutputStream().apply { write(s00Bytes); write(s01Bytes) }.toByteArray()
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar.zst",
            md5 = md5(combined),
            totalSize = combined.size.toLong(),
            parts = listOf(
                Chain.ObjectPart(f0.name, f0.length()),
                Chain.ObjectPart(f1.name, f1.length()),
            ),
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "s1",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.tencent.mm",
            compressionType = "ZSTD",
            entries = listOf(Chain.SnapshotEntry("msg.db", Chain.EntryType.FILE, 100, 1, 384, 1000, 1000, contentSha256 = sha256("msg"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val spool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (mSize, mSha) = cpStore.writeSpoolAndHash(spool) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
        }
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "dav",
                remotePath = "/remote",
                packageName = "com.tencent.mm",
                userId = 0,
                dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V1,
                createdAt = 1000L,
                updatedAt = 1000L,
                expiresAt = cpStore.defaultExpiresAt(1000L),
                snapshotId = "s1",
                expectedHeadId = null,
                compressionType = "ZSTD",
                sourceDataBytes = combined.size.toLong(),
                displayBytes = combined.size.toLong(),
                `object` = obj,
                md5Text = "${obj.md5}  user.tar.zst\n",
                manifestSha256 = mSha,
                manifestSize = mSize,
                uploadedParts = setOf(f0.name),
                originStallAbsOffsets = mapOf("user.tar.zst.part.aai" to (2L * 1024L * 1024L + 300L * 1024L)),
            ),
        )

        val remote = FakeRemoteStore()
        remote.mkdirsStrict("/remote/objects/s1_base")
        remote.uploadNewFileStrict(f0, "/remote/objects/s1_base")
        var observedMinMidStream = -1L
        remote.customUploadHandler = { localFile, remoteDir, options ->
            if (localFile.name == f1.name) {
                observedMinMidStream = options.minMidStreamStallBytes
                throw UploadRepeatedStallException(
                    remotePath = "$remoteDir/${localFile.name}",
                    stalledAtBytes = 300L * 1024L,
                    expectedBytes = localFile.length(),
                    repeatCount = 2,
                    message = "early sub-part stall",
                )
            }
            false
        }

        val loaded = cpStore.loadBySlotKey(slotKey)!!
        val ex = assertThrows(UploadFixedOffsetStallException::class.java) {
            SnapshotCommitCoordinator(remote, "/remote").commitFromCheckpoint(
                record = loaded.record,
                upload = SnapshotCommitCoordinator.UploadObject(loaded.record.`object`, cpStore.partFilesMap(loaded), loaded.record.md5Text),
                compressedManifestFile = loaded.manifestFile,
                resumeGrant = SnapshotCommitCoordinator.ResumeGrant(
                    objectId = obj.objectId,
                    uploadedParts = loaded.record.uploadedParts,
                    adaptiveResplit = SnapshotCommitCoordinator.AdaptiveResplitConfig(
                        // Realistic 32 MiB minMidStreamStallBytes default; part.size/8 would be 256 KiB here,
                        // and on a 357 MiB sub-part part.size/8 would be 44 MiB without the 256 KiB cap.
                        minMidStreamStallBytes = 32L * 1024L * 1024L,
                    ),
                    onAdaptiveResplit = { oldName, targetBytes ->
                        val res = cpStore.replacePartWithSubParts(slotKey, oldName, targetBytes, minFreeMarginBytes = 0L)
                        SnapshotCommitCoordinator.AdaptiveResplitOutcome(res.updatedObject, res.allPartFiles, res.subParts, res.manifestFile)
                    },
                    initialOriginStallAbsOffsets = loaded.record.originStallAbsOffsets.orEmpty(),
                    onOriginStallRecorded = { origin, abs -> cpStore.recordOriginStallOffset(slotKey, origin, abs) },
                ),
            )
        }
        assertTrue(
            "Fixed-offset detection on depth>0 sub-part must cap minMidStreamStallBytes at <=256KiB, actual=$observedMinMidStream",
            observedMinMidStream in 1L..(256L * 1024L),
        )
        assertEquals(2L * 1024L * 1024L + 300L * 1024L, ex.absoluteOriginStallOffset)
    }

    @Test
    fun resplitDoesNotRepeatInterPartPacingAndDepthOneWithoutHistoryCapsMinStallThreshold() {
        val cpRoot = Files.createTempDirectory("cp-nopacing-dup").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)

        // Legacy depth-1 checkpoint (s00 + s01, NO originStallAbsOffsets persisted)
        val s00Bytes = ByteArray(4 * 1024 * 1024) { 11 }
        val s01Bytes = ByteArray(4 * 1024 * 1024) { 22 }
        val f0 = File(staging, "user.tar.zst.part.aai.s00").apply { writeBytes(s00Bytes) }
        val f1 = File(staging, "user.tar.zst.part.aai.s01").apply { writeBytes(s01Bytes) }
        val combined = ByteArrayOutputStream().apply { write(s00Bytes); write(s01Bytes) }.toByteArray()
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar.zst",
            md5 = md5(combined),
            totalSize = combined.size.toLong(),
            parts = listOf(
                Chain.ObjectPart(f0.name, f0.length()),
                Chain.ObjectPart(f1.name, f1.length()),
            ),
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "s1",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.tencent.mm",
            compressionType = "ZSTD",
            entries = listOf(Chain.SnapshotEntry("msg.db", Chain.EntryType.FILE, 100, 1, 384, 1000, 1000, contentSha256 = sha256("msg"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val spool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (mSize, mSha) = cpStore.writeSpoolAndHash(spool) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
        }
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "dav",
                remotePath = "/remote",
                packageName = "com.tencent.mm",
                userId = 0,
                dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V1,
                createdAt = 1000L,
                updatedAt = 1000L,
                expiresAt = cpStore.defaultExpiresAt(1000L),
                snapshotId = "s1",
                expectedHeadId = null,
                compressionType = "ZSTD",
                sourceDataBytes = combined.size.toLong(),
                displayBytes = combined.size.toLong(),
                `object` = obj,
                md5Text = "${obj.md5}  user.tar.zst\n",
                manifestSha256 = mSha,
                manifestSize = mSize,
                originStallAbsOffsets = null,
            ),
        )

        val remote = FakeRemoteStore()
        var s01ObservedMinMidStream = -1L
        remote.customUploadHandler = { localFile, remoteDir, options ->
            if (localFile.name == "user.tar.zst.part.aai.s01") {
                s01ObservedMinMidStream = options.minMidStreamStallBytes
                // Stall at 1.5 MiB into s01 -> triggers depth-2 re-split into s01.s00 & s01.s01 (uploadedThisRun stays 1!)
                throw UploadRepeatedStallException(
                    remotePath = "$remoteDir/${localFile.name}",
                    stalledAtBytes = 1_536L * 1024L,
                    expectedBytes = localFile.length(),
                    repeatCount = 2,
                    message = "depth-1 stall",
                )
            }
            false
        }

        val loaded = cpStore.loadBySlotKey(slotKey)!!
        SnapshotCommitCoordinator(remote, "/remote").commitFromCheckpoint(
            record = loaded.record,
            upload = SnapshotCommitCoordinator.UploadObject(loaded.record.`object`, cpStore.partFilesMap(loaded), loaded.record.md5Text),
            compressedManifestFile = loaded.manifestFile,
            resumeGrant = SnapshotCommitCoordinator.ResumeGrant(
                objectId = obj.objectId,
                uploadedParts = loaded.record.uploadedParts,
                onPartUploaded = { cpStore.markPartUploaded(slotKey, it) },
                adaptiveResplit = SnapshotCommitCoordinator.AdaptiveResplitConfig(
                    minSubPartBytes = 1024L * 1024L,
                    maxSubPartBytes = 4L * 1024L * 1024L,
                    alignBytes = 256L * 1024L,
                    maxResplitDepth = 2,
                    minMidStreamStallBytes = 32L * 1024L * 1024L,
                ),
                onAdaptiveResplit = { oldName, targetBytes ->
                    val res = cpStore.replacePartWithSubParts(slotKey, oldName, targetBytes, minFreeMarginBytes = 0L)
                    SnapshotCommitCoordinator.AdaptiveResplitOutcome(res.updatedObject, res.allPartFiles, res.subParts, res.manifestFile)
                },
                initialOriginStallAbsOffsets = loaded.record.originStallAbsOffsets.orEmpty(),
                onOriginStallRecorded = { origin, abs -> cpStore.recordOriginStallOffset(slotKey, origin, abs) },
            ),
        )

        // Depth-1 sub-part without originStallAbsOffsets must still cap minMidStreamStallBytes <= 256 KiB (not 512 KiB / 32 MiB)
        assertTrue(
            "Depth-1 sub-part must cap minMidStreamStallBytes <= 256 KiB, actual=$s01ObservedMinMidStream",
            s01ObservedMinMidStream in 1L..(256L * 1024L),
        )
        // Pacing must NOT fire twice for uploadedThisRun=1 across the s01 resplit boundary!
        assertEquals(
            "Inter-part pacing must fire once per unique uploadedThisRun count (no duplicate sleep after resplit)",
            remote.pacingCalls.distinct(),
            remote.pacingCalls,
        )
        assertTrue("Expected pacing for subsequent uploaded parts", remote.pacingCalls.firstOrNull() == 1)
    }

    @Test
    fun loadBySlotKeyRejectsNullStallOffsetValueAndUnsafePartNameWithoutNpe() {
        val cpRoot = Files.createTempDirectory("cp-null-offset-npe").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })

        // Case 1: originStallAbsOffsets contains a JSON null value -> must return null without Kotlin Long unboxing NPE
        val slot1 = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        cpStore.prepareFreshSlot(slot1)
        File(cpStore.slotDir(slot1), "checkpoint.json").writeText(
            """
            {
              "schemaVersion": 1,
              "checkpointId": "cp1",
              "cloudName": "dav",
              "remotePath": "/remote",
              "packageName": "com.tencent.mm",
              "userId": 0,
              "dataType": "user",
              "mode": "v1",
              "createdAt": 1000,
              "updatedAt": 1000,
              "expiresAt": 999999999,
              "snapshotId": "s1",
              "compressionType": "ZSTD",
              "sourceDataBytes": 10,
              "displayBytes": 10,
              "object": {"objectId": "o1", "archiveName": "user.tar.zst", "md5": "abc", "totalSize": 10, "parts": [{"name": "user.tar.zst.part.aaa", "size": 10}]},
              "md5Text": "abc  user.tar.zst\n",
              "manifestSpoolName": "manifest.spool",
              "manifestSha256": "deadbeef",
              "manifestSize": 10,
              "uploadedParts": [],
              "originStallAbsOffsets": {"user.tar.zst.part.aai": null}
            }
            """.trimIndent(),
            Charsets.UTF_8,
        )
        assertNull("JSON null inside originStallAbsOffsets must be rejected cleanly without NPE", cpStore.loadBySlotKey(slot1))

        // Case 2: Path traversal in object.parts[].name -> must be rejected cleanly
        val slot2 = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "data")
        cpStore.prepareFreshSlot(slot2)
        File(cpStore.slotDir(slot2), "checkpoint.json").writeText(
            """
            {
              "schemaVersion": 1,
              "checkpointId": "cp2",
              "cloudName": "dav",
              "remotePath": "/remote",
              "packageName": "com.tencent.mm",
              "userId": 0,
              "dataType": "data",
              "mode": "v1",
              "createdAt": 1000,
              "updatedAt": 1000,
              "expiresAt": 999999999,
              "snapshotId": "s2",
              "compressionType": "ZSTD",
              "sourceDataBytes": 10,
              "displayBytes": 10,
              "object": {"objectId": "o2", "archiveName": "data.tar.zst", "md5": "abc", "totalSize": 10, "parts": [{"name": "../escape.bin", "size": 10}]},
              "md5Text": "abc  data.tar.zst\n",
              "manifestSpoolName": "manifest.spool",
              "manifestSha256": "deadbeef",
              "manifestSize": 10,
              "uploadedParts": []
            }
            """.trimIndent(),
            Charsets.UTF_8,
        )
        assertNull("Path-traversal part name must be rejected cleanly", cpStore.loadBySlotKey(slot2))
    }

    @Test
    fun validateLocalArtifactsPropagatesInterruptedExceptionAndSlidingExpiryAndStructuralChecksWork() {
        val cpRoot = Files.createTempDirectory("cp-interrupt-expiry").toFile().apply { deleteOnExit() }
        var nowMs = 1_000L
        val cpStore = SnapshotCheckpointStore(cpRoot, ttlMs = 10_000L, clockMs = { nowMs })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)

        val p0Bytes = ByteArray(128 * 1024) { 5 }
        val p1Bytes = ByteArray(128 * 1024) { 6 }
        val f0 = File(staging, "user.tar.zst.part.aaa").apply { writeBytes(p0Bytes) }
        val f1 = File(staging, "user.tar.zst.part.aab").apply { writeBytes(p1Bytes) }
        val combined = ByteArrayOutputStream().apply { write(p0Bytes); write(p1Bytes) }.toByteArray()
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar.zst",
            md5 = md5(combined),
            totalSize = combined.size.toLong(),
            parts = listOf(Chain.ObjectPart(f0.name, f0.length()), Chain.ObjectPart(f1.name, f1.length())),
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "s1",
            dataType = "user",
            createdAt = nowMs,
            archivePrefix = "com.tencent.mm",
            compressionType = "ZSTD",
            entries = listOf(Chain.SnapshotEntry("a.bin", Chain.EntryType.FILE, 10, 1, 384, 1000, 1000, contentSha256 = sha256("a"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val spool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (mSize, mSha) = cpStore.writeSpoolAndHash(spool) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
        }
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "dav",
                remotePath = "/remote",
                packageName = "com.tencent.mm",
                userId = 0,
                dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V1,
                createdAt = nowMs,
                updatedAt = nowMs,
                expiresAt = cpStore.defaultExpiresAt(nowMs), // 11_000L
                snapshotId = "s1",
                expectedHeadId = null,
                compressionType = "ZSTD",
                sourceDataBytes = combined.size.toLong(),
                displayBytes = combined.size.toLong(),
                `object` = obj,
                md5Text = "${obj.md5}  user.tar.zst\n",
                manifestSha256 = mSha,
                manifestSize = mSize,
            ),
        )

        // 1. User cancellation (thread interrupt) during validateLocalArtifacts must rethrow InterruptedIOException, NOT report corrupt
        val loaded = cpStore.loadBySlotKey(slotKey)!!
        try {
            Thread.currentThread().interrupt()
            assertThrows(java.io.InterruptedIOException::class.java) {
                cpStore.validateLocalArtifacts(loaded, verifyPartMd5 = false)
            }
        } finally {
            Thread.interrupted()
        }

        // 2. Sliding expiresAt: active resume crossing original expiresAt must still record progress & resplit cleanly
        nowMs = 15_000L // past original expiresAt (11_000L)
        cpStore.markPartUploaded(slotKey, f0.name)
        val refreshed = cpStore.loadBySlotKey(slotKey)
        assertNotNull("markPartUploaded during active resume must slide expiresAt forward", refreshed)
        assertTrue(f0.name in refreshed!!.record.uploadedParts)
        assertEquals(25_000L, refreshed.record.expiresAt)

        // 3. Structural validation in isValidRecord rejects mismatched totalSize & duplicate part names
        val badSlot = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "data")
        cpStore.prepareFreshSlot(badSlot)
        File(cpStore.slotDir(badSlot), "checkpoint.json").writeText(
            """
            {
              "schemaVersion": 1, "checkpointId": "cpbad", "cloudName": "dav", "remotePath": "/remote",
              "packageName": "com.tencent.mm", "userId": 0, "dataType": "data", "mode": "v1",
              "createdAt": 1000, "updatedAt": 1000, "expiresAt": 999999, "snapshotId": "s1",
              "compressionType": "ZSTD", "sourceDataBytes": 20, "displayBytes": 20,
              "object": {"objectId": "o1", "archiveName": "data.tar.zst", "md5": "abc", "totalSize": 999, "parts": [{"name": "data.tar.zst.part.aaa", "size": 10}]},
              "md5Text": "abc  data.tar.zst\n", "manifestSpoolName": "manifest.spool", "manifestSha256": "deadbeef", "manifestSize": 10, "uploadedParts": []
            }
            """.trimIndent(),
            Charsets.UTF_8,
        )
        assertNull("Mismatched sum(parts) != totalSize must be rejected by isValidRecord", cpStore.loadBySlotKey(badSlot))
    }

    @Test
    fun commitFromCheckpointRejectsStaleManifestSpoolWhenResplitReturnsNullManifestFile() {
        val cpRoot = Files.createTempDirectory("cp-null-manifest-resplit").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)

        val bytes = ByteArray(2 * 1024 * 1024) { 4 }
        val partFile = File(staging, "user.tar.zst.part.aaa").apply { writeBytes(bytes) }
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar.zst",
            md5 = md5(bytes),
            totalSize = bytes.size.toLong(),
            parts = listOf(Chain.ObjectPart(partFile.name, partFile.length())),
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "s1",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.tencent.mm",
            compressionType = "ZSTD",
            entries = listOf(Chain.SnapshotEntry("msg.db", Chain.EntryType.FILE, 100, 1, 384, 1000, 1000, contentSha256 = sha256("msg"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val spool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (mSize, mSha) = cpStore.writeSpoolAndHash(spool) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
        }
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "dav",
                remotePath = "/remote",
                packageName = "com.tencent.mm",
                userId = 0,
                dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V1,
                createdAt = 1000L,
                updatedAt = 1000L,
                expiresAt = cpStore.defaultExpiresAt(1000L),
                snapshotId = "s1",
                expectedHeadId = null,
                compressionType = "ZSTD",
                sourceDataBytes = bytes.size.toLong(),
                displayBytes = bytes.size.toLong(),
                `object` = obj,
                md5Text = "${obj.md5}  user.tar.zst\n",
                manifestSha256 = mSha,
                manifestSize = mSize,
            ),
        )

        val remote = FakeRemoteStore()
        remote.customUploadHandler = { localFile, remoteDir, _ ->
            if (localFile.name == partFile.name) {
                throw UploadRepeatedStallException(
                    remotePath = "$remoteDir/${localFile.name}",
                    stalledAtBytes = 1024L * 1024L,
                    expectedBytes = localFile.length(),
                    repeatCount = 2,
                    message = "stall",
                )
            }
            false
        }
        val loaded = cpStore.loadBySlotKey(slotKey)!!
        val ex = assertThrows(SnapshotStoreException::class.java) {
            SnapshotCommitCoordinator(remote, "/remote").commitFromCheckpoint(
                record = loaded.record,
                upload = SnapshotCommitCoordinator.UploadObject(loaded.record.`object`, cpStore.partFilesMap(loaded), loaded.record.md5Text),
                compressedManifestFile = loaded.manifestFile,
                resumeGrant = SnapshotCommitCoordinator.ResumeGrant(
                    objectId = obj.objectId,
                    uploadedParts = emptySet(),
                    adaptiveResplit = SnapshotCommitCoordinator.AdaptiveResplitConfig(
                        minSubPartBytes = 512L * 1024L,
                        maxSubPartBytes = 2L * 1024L * 1024L,
                        alignBytes = 256L * 1024L,
                        minMidStreamStallBytes = 256L * 1024L,
                    ),
                    onAdaptiveResplit = { oldName, targetBytes ->
                        val res = cpStore.replacePartWithSubParts(slotKey, oldName, targetBytes, minFreeMarginBytes = 0L)
                        // Intentionally return updatedManifestFile = null to verify coordinator refuses stale manifest upload
                        SnapshotCommitCoordinator.AdaptiveResplitOutcome(res.updatedObject, res.allPartFiles, res.subParts, updatedManifestFile = null)
                    },
                ),
            )
        }
        assertTrue(ex.message!!.contains("without an updated manifest spool"))
    }

    @Test
    fun adaptiveResplitPropagatesInterruptedIOExceptionInsteadOfMaskingAsStall() {
        val cpRoot = Files.createTempDirectory("cp-resplit-interrupt").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        val bytes = ByteArray(2 * 1024 * 1024) { (it % 251).toByte() }
        val partFile = File(staging, "user.tar.zst.part.aai").apply { writeBytes(bytes) }
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar.zst",
            md5 = md5(bytes),
            totalSize = bytes.size.toLong(),
            parts = listOf(Chain.ObjectPart(partFile.name, partFile.length())),
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "s1",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.tencent.mm",
            compressionType = "ZSTD",
            entries = listOf(Chain.SnapshotEntry("msg.db", Chain.EntryType.FILE, 100, 1, 384, 1000, 1000, contentSha256 = sha256("msg"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val spool = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (mSize, mSha) = cpStore.writeSpoolAndHash(spool) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
        }
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "dav",
                remotePath = "/remote",
                packageName = "com.tencent.mm",
                userId = 0,
                dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V1,
                createdAt = 1000L,
                updatedAt = 1000L,
                expiresAt = cpStore.defaultExpiresAt(1000L),
                snapshotId = "s1",
                expectedHeadId = null,
                compressionType = "ZSTD",
                sourceDataBytes = bytes.size.toLong(),
                displayBytes = bytes.size.toLong(),
                `object` = obj,
                md5Text = "${obj.md5}  user.tar.zst\n",
                manifestSha256 = mSha,
                manifestSize = mSize,
            ),
        )
        val remote = FakeRemoteStore()
        remote.customUploadHandler = { localFile, remoteDir, _ ->
            throw UploadRepeatedStallException(
                remotePath = "$remoteDir/${localFile.name}",
                stalledAtBytes = 1024L * 1024L,
                expectedBytes = localFile.length(),
                repeatCount = 2,
                message = "stall",
            )
        }
        val loaded = cpStore.loadBySlotKey(slotKey)!!
        assertThrows(java.io.InterruptedIOException::class.java) {
            SnapshotCommitCoordinator(remote, "/remote").commitFromCheckpoint(
                record = loaded.record,
                upload = SnapshotCommitCoordinator.UploadObject(loaded.record.`object`, cpStore.partFilesMap(loaded), loaded.record.md5Text),
                compressedManifestFile = loaded.manifestFile,
                resumeGrant = SnapshotCommitCoordinator.ResumeGrant(
                    objectId = obj.objectId,
                    uploadedParts = emptySet(),
                    adaptiveResplit = SnapshotCommitCoordinator.AdaptiveResplitConfig(
                        minSubPartBytes = 512L * 1024L,
                        maxSubPartBytes = 2L * 1024L * 1024L,
                        alignBytes = 256L * 1024L,
                        minMidStreamStallBytes = 256L * 1024L,
                    ),
                    onAdaptiveResplit = { _, _ ->
                        throw java.io.InterruptedIOException("user cancelled during resplit")
                    },
                ),
            )
        }
    }

    @Test
    fun invalidCheckpointModeRejectedByLoadAndPurgedByCleanup() {
        val cpRoot = Files.createTempDirectory("cp-bad-mode").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        val partFile = File(staging, "user.tar.zst.part.aaa").apply { writeBytes(ByteArray(1024) { 1 }) }
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar.zst",
            md5 = md5(partFile.readBytes()),
            totalSize = partFile.length(),
            parts = listOf(Chain.ObjectPart(partFile.name, partFile.length())),
        )
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "dav",
                remotePath = "/remote",
                packageName = "com.tencent.mm",
                userId = 0,
                dataType = "user",
                mode = "v3_corrupt",
                createdAt = 1000L,
                updatedAt = 1000L,
                expiresAt = cpStore.defaultExpiresAt(1000L),
                snapshotId = "s1",
                expectedHeadId = null,
                compressionType = "ZSTD",
                sourceDataBytes = 1024L,
                displayBytes = 1024L,
                `object` = obj,
                md5Text = "${obj.md5}  user.tar.zst\n",
                manifestSha256 = sha256("m"),
                manifestSize = 10L,
            ),
        )
        assertNull("Invalid mode must be rejected by loadBySlotKey", cpStore.loadBySlotKey(slotKey))
        assertTrue("Invalid mode slot must be eligible for cleanup", slotKey in cpStore.findExpiredSlotKeys())
    }

    @Test
    fun resumedUnconfirmedMissingRemotePartCanAdaptivelyResplit() {
        val cpRoot = Files.createTempDirectory("cp-unconfirmed-resplit").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        val p1Bytes = ByteArray(16 * 1024) { (it % 251).toByte() }
        val p2Bytes = ByteArray(16 * 1024) { ((it * 7 + 3) % 251).toByte() }
        val p1 = File(staging, "user.tar.zst.part.aaa").apply { writeBytes(p1Bytes) }
        val p2 = File(staging, "user.tar.zst.part.aab").apply { writeBytes(p2Bytes) }
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar.zst",
            md5 = md5(p1Bytes + p2Bytes),
            totalSize = (p1Bytes.size + p2Bytes.size).toLong(),
            parts = listOf(
                Chain.ObjectPart(p1.name, p1.length()),
                Chain.ObjectPart(p2.name, p2.length()),
            ),
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "s1",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.tencent.mm",
            compressionType = "ZSTD",
            entries = listOf(Chain.SnapshotEntry("a.bin", Chain.EntryType.FILE, 100, 1, 384, 1000, 1000, contentSha256 = sha256("a"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val manifestFile = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (manifestSize, manifestSha) = cpStore.writeSpoolAndHash(manifestFile) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
        }
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "dav",
                remotePath = "/remote",
                packageName = "com.tencent.mm",
                userId = 0,
                dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V1,
                createdAt = 1000L,
                updatedAt = 1000L,
                expiresAt = cpStore.defaultExpiresAt(1000L),
                snapshotId = "s1",
                expectedHeadId = null,
                compressionType = "ZSTD",
                sourceDataBytes = 100L,
                displayBytes = obj.totalSize,
                `object` = obj,
                md5Text = "${obj.md5}  user.tar.zst\n",
                manifestSha256 = manifestSha,
                manifestSize = manifestSize,
                // Pretend Run 1 marked both p1 and p2 as uploaded, but p2 disappeared from remote before Run 2
                uploadedParts = setOf(p1.name, p2.name),
            ),
        )

        val remote = FakeRemoteStore()
        val coordinator = SnapshotCommitCoordinator(remote, "/remote")
        val objDir = coordinator.objectDir(obj.objectId)
        remote.mkdirsStrict(objDir)
        remote.files["$objDir/${p1.name}"] = p1Bytes
        // p2 is intentionally ABSENT on remote despite being in checkpoint.uploadedParts!

        remote.customUploadHandler = { localFile, remoteDir, _ ->
            if (localFile.name == p2.name) {
                throw UploadRepeatedStallException(
                    remotePath = "$remoteDir/${localFile.name}",
                    stalledAtBytes = 8 * 1024L,
                    expectedBytes = localFile.length(),
                    repeatCount = 2,
                    message = "stalled at 8KiB on re-upload of missing remote part",
                )
            }
            false
        }
        val loaded = cpStore.loadBySlotKey(slotKey)!!
        val grant = SnapshotCommitCoordinator.ResumeGrant(
            objectId = obj.objectId,
            uploadedParts = loaded.record.uploadedParts,
            onPartUploaded = { cpStore.markPartUploaded(slotKey, it) },
            onPartUnconfirmed = { cpStore.markPartUnconfirmed(slotKey, it) },
            onMd5Uploaded = { cpStore.markMd5Uploaded(slotKey) },
            adaptiveResplit = SnapshotCommitCoordinator.AdaptiveResplitConfig(
                minSubPartBytes = 4 * 1024L,
                maxSubPartBytes = 8 * 1024L,
                alignBytes = 1024L,
                minMidStreamStallBytes = 1024L,
            ),
            onAdaptiveResplit = { oldName, target ->
                val res = cpStore.replacePartWithSubParts(slotKey, oldName, target, minFreeMarginBytes = 0L)
                SnapshotCommitCoordinator.AdaptiveResplitOutcome(
                    updatedObject = res.updatedObject,
                    updatedPartFiles = res.allPartFiles,
                    subParts = res.subParts,
                    updatedManifestFile = res.manifestFile,
                )
            },
        )
        val upload = SnapshotCommitCoordinator.UploadObject(
            `object` = obj,
            partFiles = cpStore.partFilesMap(loaded),
            md5Text = loaded.record.md5Text,
        )
        coordinator.commitFromCheckpoint(
            record = loaded.record,
            upload = upload,
            compressedManifestFile = loaded.manifestFile,
            resumeGrant = grant,
            publishHead = true,
        )
        val finalManifest = coordinator.readManifest("s1")!!
        val finalNames = finalManifest.base.parts.map { it.name }
        assertTrue("Expected p2 to be adaptively re-split into .s00/.s01, got $finalNames", finalNames.any { it.startsWith("${p2.name}.s") })
        val reassembled = finalManifest.base.parts.fold(ByteArray(0)) { acc, part ->
            acc + remote.files.getValue("$objDir/${part.name}")
        }
        assertEquals(obj.md5, md5(reassembled))
    }

    @Test
    fun proactivelyResplitOriginPersistedAcrossResumeAvoidsFalseFixedOffsetStall() {
        val cpRoot = Files.createTempDirectory("cp-proactive-persist").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        val s00 = File(staging, "user.tar.zst.part.aac.s00").apply { writeBytes(ByteArray(4 * 1024) { 1 }) }
        val s01 = File(staging, "user.tar.zst.part.aac.s01").apply { writeBytes(ByteArray(4 * 1024) { 2 }) }
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar.zst",
            md5 = md5(s00.readBytes() + s01.readBytes()),
            totalSize = s00.length() + s01.length(),
            parts = listOf(
                Chain.ObjectPart(s00.name, s00.length()),
                Chain.ObjectPart(s01.name, s01.length()),
            ),
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "s1",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.tencent.mm",
            compressionType = "ZSTD",
            entries = listOf(Chain.SnapshotEntry("a.bin", Chain.EntryType.FILE, 100, 1, 384, 1000, 1000, contentSha256 = sha256("a"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val manifestFile = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (manifestSize, manifestSha) = cpStore.writeSpoolAndHash(manifestFile) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
        }
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "dav",
                remotePath = "/remote",
                packageName = "com.tencent.mm",
                userId = 0,
                dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V1,
                createdAt = 1000L,
                updatedAt = 1000L,
                expiresAt = cpStore.defaultExpiresAt(1000L),
                snapshotId = "s1",
                expectedHeadId = null,
                compressionType = "ZSTD",
                sourceDataBytes = 100L,
                displayBytes = obj.totalSize,
                `object` = obj,
                md5Text = "${obj.md5}  user.tar.zst\n",
                manifestSha256 = manifestSha,
                manifestSize = manifestSize,
                uploadedParts = setOf(s00.name),
            ),
        )
        cpStore.recordProactivelyResplitOrigin(slotKey, "user.tar.zst.part.aac")

        val loaded = cpStore.loadBySlotKey(slotKey)!!
        assertEquals(setOf("user.tar.zst.part.aac"), loaded.record.proactivelyResplitOrigins)

        val remote = FakeRemoteStore()
        val coordinator = SnapshotCommitCoordinator(remote, "/remote")
        val objDir = coordinator.objectDir(obj.objectId)
        remote.mkdirsStrict(objDir)
        remote.files["$objDir/${s00.name}"] = s00.readBytes()

        var observedAbortOnRepeatedStall: Boolean? = null
        remote.customUploadHandler = { localFile, remoteDir, options ->
            observedAbortOnRepeatedStall = options.abortOnRepeatedSameOffsetStall
            throw UploadRepeatedStallException(
                remotePath = "$remoteDir/${localFile.name}",
                stalledAtBytes = 2 * 1024L,
                expectedBytes = localFile.length(),
                repeatCount = 2,
                message = "stalled on proactively resplit minSubPartBytes sub-part",
            )
        }
        val grant = SnapshotCommitCoordinator.ResumeGrant(
            objectId = obj.objectId,
            uploadedParts = loaded.record.uploadedParts,
            initialProactivelyResplitOrigins = loaded.record.proactivelyResplitOrigins.orEmpty(),
            adaptiveResplit = SnapshotCommitCoordinator.AdaptiveResplitConfig(
                minSubPartBytes = 4 * 1024L, // s01 == minSubPartBytes -> cannot split further
                maxSubPartBytes = 8 * 1024L,
                alignBytes = 1024L,
                minMidStreamStallBytes = 1024L,
            ),
            onAdaptiveResplit = { oldName, target ->
                val res = cpStore.replacePartWithSubParts(slotKey, oldName, target, minFreeMarginBytes = 0L)
                SnapshotCommitCoordinator.AdaptiveResplitOutcome(
                    updatedObject = res.updatedObject,
                    updatedPartFiles = res.allPartFiles,
                    subParts = res.subParts,
                    updatedManifestFile = res.manifestFile,
                )
            },
        )
        val thrown = assertThrows(UploadRepeatedStallException::class.java) {
            coordinator.commitFromCheckpoint(
                record = loaded.record,
                upload = SnapshotCommitCoordinator.UploadObject(obj, cpStore.partFilesMap(loaded), loaded.record.md5Text),
                compressedManifestFile = loaded.manifestFile,
                resumeGrant = grant,
                publishHead = true,
            )
        }
        assertFalse("Proactively resplit sub-part without prior origin stall must NOT be misclassified as UploadFixedOffsetStallException", thrown is UploadFixedOffsetStallException)
        assertEquals(false, observedAbortOnRepeatedStall)
    }

    @Test
    fun v2CheckpointMissingExpectedHeadOrRepIdIsRejectedAsCorrupt() {
        val cpRoot = Files.createTempDirectory("cp-v2-missing-expected").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        val partFile = File(staging, "user.tar.zst").apply { writeBytes(ByteArray(1024) { 5 }) }
        val obj = Chain.SnapshotObject(
            objectId = "s1_obj",
            archiveName = "user.tar.zst",
            md5 = md5(partFile.readBytes()),
            totalSize = partFile.length(),
            parts = listOf(Chain.ObjectPart(partFile.name, partFile.length())),
        )
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "dav",
                remotePath = "/remote",
                packageName = "com.tencent.mm",
                userId = 0,
                dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V2,
                createdAt = 1000L,
                updatedAt = 1000L,
                expiresAt = cpStore.defaultExpiresAt(1000L),
                snapshotId = "s1",
                representationId = "r1",
                expectedHeadId = null, // corrupt for v2!
                expectedRepresentationId = null, // corrupt for v2!
                compressionType = "ZSTD",
                sourceDataBytes = 1024L,
                displayBytes = 1024L,
                `object` = obj,
                md5Text = "${obj.md5}  user.tar.zst\n",
                manifestSha256 = sha256("m"),
                manifestSize = 10L,
                manifestChecksumText = "${sha256("m")}  r1.manifest.json\n",
            ),
        )
        assertNull("v2 checkpoint with missing expectedHeadId/expectedRepresentationId must be rejected", cpStore.loadBySlotKey(slotKey))
        assertTrue("Corrupt v2 checkpoint slot must be eligible for cleanup", slotKey in cpStore.findExpiredSlotKeys())
    }

    @Test
    fun commitFromCheckpointRejectsStaleExistingRemoteManifestAfterAdaptiveResplit() {
        val cpRoot = Files.createTempDirectory("cp-stale-remote-manifest").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        val p1Bytes = ByteArray(16 * 1024) { (it % 251).toByte() }
        val p2Bytes = ByteArray(16 * 1024) { ((it * 5 + 1) % 251).toByte() }
        val p1 = File(staging, "user.tar.zst.part.aaa").apply { writeBytes(p1Bytes) }
        val p2 = File(staging, "user.tar.zst.part.aab").apply { writeBytes(p2Bytes) }
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar.zst",
            md5 = md5(p1Bytes + p2Bytes),
            totalSize = (p1Bytes.size + p2Bytes.size).toLong(),
            parts = listOf(
                Chain.ObjectPart(p1.name, p1.length()),
                Chain.ObjectPart(p2.name, p2.length()),
            ),
        )
        val staleManifest = Chain.SnapshotManifest(
            snapshotId = "s1",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.tencent.mm",
            compressionType = "ZSTD",
            entries = listOf(Chain.SnapshotEntry("a.bin", Chain.EntryType.FILE, 100, 1, 384, 1000, 1000, contentSha256 = sha256("a"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val manifestFile = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (manifestSize, manifestSha) = cpStore.writeSpoolAndHash(manifestFile) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(staleManifest, it) }
        }
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "dav",
                remotePath = "/remote",
                packageName = "com.tencent.mm",
                userId = 0,
                dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V1,
                createdAt = 1000L,
                updatedAt = 1000L,
                expiresAt = cpStore.defaultExpiresAt(1000L),
                snapshotId = "s1",
                expectedHeadId = null,
                compressionType = "ZSTD",
                sourceDataBytes = 100L,
                displayBytes = obj.totalSize,
                `object` = obj,
                md5Text = "${obj.md5}  user.tar.zst\n",
                manifestSha256 = manifestSha,
                manifestSize = manifestSize,
                uploadedParts = setOf(p1.name, p2.name),
            ),
        )

        val remote = FakeRemoteStore()
        val coordinator = SnapshotCommitCoordinator(remote, "/remote")
        val objDir = coordinator.objectDir(obj.objectId)
        remote.mkdirsStrict(objDir)
        remote.files["$objDir/${p1.name}"] = p1Bytes
        // Pre-upload Run 1's manifest referencing unsplit part.aab (simulating deferred batch head publish where part.aab later vanished)
        remote.files[coordinator.manifestPath("s1")] = manifestFile.readBytes()

        remote.customUploadHandler = { localFile, remoteDir, _ ->
            if (localFile.name == p2.name) {
                throw UploadRepeatedStallException(
                    remotePath = "$remoteDir/${localFile.name}",
                    stalledAtBytes = 8 * 1024L,
                    expectedBytes = localFile.length(),
                    repeatCount = 2,
                    message = "stalled on missing remote part re-upload",
                )
            }
            false
        }
        val loaded = cpStore.loadBySlotKey(slotKey)!!
        val grant = SnapshotCommitCoordinator.ResumeGrant(
            objectId = obj.objectId,
            uploadedParts = loaded.record.uploadedParts,
            onPartUploaded = { cpStore.markPartUploaded(slotKey, it) },
            onPartUnconfirmed = { cpStore.markPartUnconfirmed(slotKey, it) },
            onMd5Uploaded = { cpStore.markMd5Uploaded(slotKey) },
            adaptiveResplit = SnapshotCommitCoordinator.AdaptiveResplitConfig(
                minSubPartBytes = 4 * 1024L,
                maxSubPartBytes = 8 * 1024L,
                alignBytes = 1024L,
                minMidStreamStallBytes = 1024L,
            ),
            onAdaptiveResplit = { oldName, target ->
                val res = cpStore.replacePartWithSubParts(slotKey, oldName, target, minFreeMarginBytes = 0L)
                SnapshotCommitCoordinator.AdaptiveResplitOutcome(
                    updatedObject = res.updatedObject,
                    updatedPartFiles = res.allPartFiles,
                    subParts = res.subParts,
                    updatedManifestFile = res.manifestFile,
                )
            },
        )
        val ex = assertThrows(SnapshotStoreException::class.java) {
            coordinator.commitFromCheckpoint(
                record = loaded.record,
                upload = SnapshotCommitCoordinator.UploadObject(obj, cpStore.partFilesMap(loaded), loaded.record.md5Text),
                compressedManifestFile = loaded.manifestFile,
                resumeGrant = grant,
                publishHead = true,
            )
        }
        assertTrue("Expected manifest mismatch rejection, got: ${ex.message}", ex.message!!.contains("manifest mismatch"))
        assertNull("Head must NOT be published pointing to a stale manifest", coordinator.readHead())
    }

    @Test
    fun commitFromCheckpointRejectsConcurrentFlattenToV2Representation() {
        val cpRoot = Files.createTempDirectory("cp-v1-cas-rep").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        val partBytes = ByteArray(1024) { 7 }
        val partFile = File(staging, "user.tar.zst").apply { writeBytes(partBytes) }
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar.zst",
            md5 = md5(partBytes),
            totalSize = partBytes.size.toLong(),
            parts = listOf(Chain.ObjectPart(partFile.name, partFile.length())),
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "s1",
            parentSnapshotId = "s0",
            dataType = "user",
            createdAt = 2000L,
            archivePrefix = "com.tencent.mm",
            compressionType = "ZSTD",
            entries = listOf(Chain.SnapshotEntry("a.bin", Chain.EntryType.FILE, 10, 1, 384, 1000, 1000, contentSha256 = sha256("a"))),
            base = obj,
            ancestorIds = listOf("s0"),
        )
        val manifestFile = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (manifestSize, manifestSha) = cpStore.writeSpoolAndHash(manifestFile) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
        }
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "dav",
                remotePath = "/remote",
                packageName = "com.tencent.mm",
                userId = 0,
                dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V1,
                createdAt = 1000L,
                updatedAt = 1000L,
                expiresAt = cpStore.defaultExpiresAt(1000L),
                snapshotId = "s1",
                expectedHeadId = "s0",
                compressionType = "ZSTD",
                sourceDataBytes = 10L,
                displayBytes = obj.totalSize,
                `object` = obj,
                md5Text = "${obj.md5}  user.tar.zst\n",
                manifestSha256 = manifestSha,
                manifestSize = manifestSize,
            ),
        )

        val remote = FakeRemoteStore()
        val coordinator = SnapshotCommitCoordinator(remote, "/remote")
        // Initial head is v1 pointing to s0 with parent manifest present
        val initialHead = Chain.SnapshotHead(
            schemaVersion = Chain.SCHEMA_VERSION,
            snapshots = mapOf("user" to "s0"),
        )
        remote.files[coordinator.headPath()] = Chain.serializeHead(initialHead).toByteArray(Charsets.UTF_8)
        remote.files[coordinator.manifestPath("s0")] = manifestFile.readBytes()

        // Simulate concurrent v1->v2 flatten happening during part upload (after pre-check, before publishSingleHeadV1)
        val flattenedHead = Chain.SnapshotHead(
            schemaVersion = 2,
            snapshots = mapOf("user" to "s0"),
            representations = mapOf("user" to "rep-v2"),
        )
        remote.customUploadHandler = { _, _, _ ->
            remote.files[coordinator.headPath()] = Chain.serializeHead(flattenedHead).toByteArray(Charsets.UTF_8)
            false
        }
        val loaded = cpStore.loadBySlotKey(slotKey)!!
        assertThrows(CheckpointHeadMismatchException::class.java) {
            coordinator.commitFromCheckpoint(
                record = loaded.record,
                upload = SnapshotCommitCoordinator.UploadObject(obj, cpStore.partFilesMap(loaded), loaded.record.md5Text),
                compressedManifestFile = loaded.manifestFile,
                resumeGrant = SnapshotCommitCoordinator.ResumeGrant(objectId = obj.objectId, uploadedParts = emptySet()),
                publishHead = true,
            )
        }
        val afterHead = coordinator.readHead()!!
        assertEquals("s0", afterHead.snapshots["user"])
        assertEquals("rep-v2", afterHead.representations["user"])
    }

    @Test
    fun replacePartWithSubPartsStoragePreCheckAccountsForManifestSpoolSize() {
        val cpRoot = Files.createTempDirectory("cp-manifest-space").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        val partBytes = ByteArray(8 * 1024) { 3 }
        val partFile = File(staging, "user.tar.zst.part.aaa").apply { writeBytes(partBytes) }
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar.zst",
            md5 = md5(partBytes),
            totalSize = partBytes.size.toLong(),
            parts = listOf(Chain.ObjectPart(partFile.name, partFile.length())),
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "s1",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.tencent.mm",
            compressionType = "ZSTD",
            entries = (1..200).map { i ->
                Chain.SnapshotEntry("f_$i.bin", Chain.EntryType.FILE, 100, 1, 384, 1000, 1000, contentSha256 = sha256("f_$i"))
            },
            base = obj,
            ancestorIds = emptyList(),
        )
        val manifestFile = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (manifestSize, manifestSha) = cpStore.writeSpoolAndHash(manifestFile) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
        }
        assertTrue("Manifest spool must be non-empty", manifestSize > 100L)
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "dav",
                remotePath = "/remote",
                packageName = "com.tencent.mm",
                userId = 0,
                dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V1,
                createdAt = 1000L,
                updatedAt = 1000L,
                expiresAt = cpStore.defaultExpiresAt(1000L),
                snapshotId = "s1",
                expectedHeadId = null,
                compressionType = "ZSTD",
                sourceDataBytes = 100L,
                displayBytes = obj.totalSize,
                `object` = obj,
                md5Text = "${obj.md5}  user.tar.zst\n",
                manifestSha256 = manifestSha,
                manifestSize = manifestSize,
            ),
        )
        val usable = staging.usableSpace
        assertTrue("Expected positive usableSpace", usable > partFile.length() + manifestSize)
        // Pick margin so (partSize + margin) < usable, but (partSize + manifestSize + margin) > usable
        val tightMargin = usable - partFile.length() - 1L
        val ex = assertThrows(java.io.IOException::class.java) {
            cpStore.replacePartWithSubParts(
                slotKey = slotKey,
                oldPartName = partFile.name,
                targetSubPartBytes = 4 * 1024L,
                minFreeMarginBytes = tightMargin,
            )
        }
        assertTrue("Expected insufficient storage error, got: ${ex.message}", ex.message!!.contains("Insufficient local storage"))
        assertFalse("Must fail before creating any sub-part file", File(staging, "user.tar.zst.part.aaa.s00").exists())
    }

    @Test
    fun commitFromCheckpointAllowsV1CompressionSwitchBaseManifestReuse() {
        val cpRoot = Files.createTempDirectory("cp-v1-comp-switch").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        val partBytes = ByteArray(4 * 1024) { 7 }
        val partFile = File(staging, "user.tar.lz4").apply { writeBytes(partBytes) }
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar.lz4",
            md5 = md5(partBytes),
            totalSize = partBytes.size.toLong(),
            parts = listOf(Chain.ObjectPart(partFile.name, partFile.length())),
        )
        // Compression switch v1->v1: new base manifest has parentSnapshotId = null, deltaSteps = empty
        // while checkpoint record has expectedHeadId = "s0" (the prior ZSTD head).
        val newBaseManifest = Chain.SnapshotManifest(
            snapshotId = "s1",
            parentSnapshotId = null,
            dataType = "user",
            createdAt = 2000L,
            archivePrefix = "com.tencent.mm",
            compressionType = "LZ4",
            entries = listOf(Chain.SnapshotEntry("a.bin", Chain.EntryType.FILE, 10, 1, 384, 1000, 1000, contentSha256 = sha256("a"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val manifestFile = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (manifestSize, manifestSha) = cpStore.writeSpoolAndHash(manifestFile) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(newBaseManifest, it) }
        }
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "dav",
                remotePath = "/remote",
                packageName = "com.tencent.mm",
                userId = 0,
                dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V1,
                createdAt = 1000L,
                updatedAt = 1000L,
                expiresAt = cpStore.defaultExpiresAt(1000L),
                snapshotId = "s1",
                expectedHeadId = "s0",
                expectedRepresentationId = null,
                compressionType = "LZ4",
                sourceDataBytes = 10L,
                displayBytes = obj.totalSize,
                `object` = obj,
                md5Text = "${obj.md5}  user.tar.lz4\n",
                manifestSha256 = manifestSha,
                manifestSize = manifestSize,
            ),
        )
        val remote = FakeRemoteStore()
        val coordinator = SnapshotCommitCoordinator(remote, "/remote")
        val oldHead = Chain.SnapshotHead(schemaVersion = Chain.SCHEMA_VERSION, snapshots = mapOf("user" to "s0"))
        remote.files[coordinator.headPath()] = Chain.serializeHead(oldHead).toByteArray(Charsets.UTF_8)
        remote.files[coordinator.manifestPath("s0")] = manifestFile.readBytes()
        // Pre-populate remote s1 manifest (e.g., from deferred batch interrupted before head publication)
        remote.files[coordinator.manifestPath("s1")] = manifestFile.readBytes()

        val loaded = cpStore.loadBySlotKey(slotKey)!!
        val published = coordinator.commitFromCheckpoint(
            record = loaded.record,
            upload = SnapshotCommitCoordinator.UploadObject(obj, cpStore.partFilesMap(loaded), loaded.record.md5Text),
            compressedManifestFile = loaded.manifestFile,
            resumeGrant = SnapshotCommitCoordinator.ResumeGrant(objectId = obj.objectId, uploadedParts = emptySet()),
            publishHead = true,
        )
        assertEquals("s1", published.snapshots["user"])
        assertNull(published.representations["user"])
    }

    @Test
    fun commitFromCheckpointSupportsV2ToV1CompressionSwitchAndEnforcesRepCas() {
        val cpRoot = Files.createTempDirectory("cp-v2-to-v1-switch").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        val partBytes = ByteArray(4 * 1024) { 9 }
        val partFile = File(staging, "user.tar.lz4").apply { writeBytes(partBytes) }
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar.lz4",
            md5 = md5(partBytes),
            totalSize = partBytes.size.toLong(),
            parts = listOf(Chain.ObjectPart(partFile.name, partFile.length())),
        )
        val newBaseManifest = Chain.SnapshotManifest(
            snapshotId = "s1",
            parentSnapshotId = null,
            dataType = "user",
            createdAt = 2000L,
            archivePrefix = "com.tencent.mm",
            compressionType = "LZ4",
            entries = listOf(Chain.SnapshotEntry("a.bin", Chain.EntryType.FILE, 10, 1, 384, 1000, 1000, contentSha256 = sha256("a"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val manifestFile = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (manifestSize, manifestSha) = cpStore.writeSpoolAndHash(manifestFile) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(newBaseManifest, it) }
        }
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "dav",
                remotePath = "/remote",
                packageName = "com.tencent.mm",
                userId = 0,
                dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V1,
                createdAt = 1000L,
                updatedAt = 1000L,
                expiresAt = cpStore.defaultExpiresAt(1000L),
                snapshotId = "s1",
                expectedHeadId = "s0",
                expectedRepresentationId = "rep-v2-old",
                compressionType = "LZ4",
                sourceDataBytes = 10L,
                displayBytes = obj.totalSize,
                `object` = obj,
                md5Text = "${obj.md5}  user.tar.lz4\n",
                manifestSha256 = manifestSha,
                manifestSize = manifestSize,
            ),
        )
        val remote = FakeRemoteStore()
        val coordinator = SnapshotCommitCoordinator(remote, "/remote")
        val logicalStore = PackageLogicalSnapshotStore(remote, "/remote")
        val v2Head = Chain.SnapshotHead(
            schemaVersion = 2,
            snapshots = mapOf("user" to "s0"),
            representations = mapOf("user" to "rep-v2-old"),
        )
        remote.files[coordinator.headPath()] = Chain.serializeHead(v2Head).toByteArray(Charsets.UTF_8)
        // Note: v2 advance has NO snapshots/s0.json — only representations/rep-v2-old.json
        remote.files[logicalStore.representationPath("rep-v2-old")] = "{}".toByteArray(Charsets.UTF_8)

        val loaded = cpStore.loadBySlotKey(slotKey)!!
        val published = coordinator.commitFromCheckpoint(
            record = loaded.record,
            upload = SnapshotCommitCoordinator.UploadObject(obj, cpStore.partFilesMap(loaded), loaded.record.md5Text),
            compressedManifestFile = loaded.manifestFile,
            resumeGrant = SnapshotCommitCoordinator.ResumeGrant(objectId = obj.objectId, uploadedParts = emptySet()),
            publishHead = true,
        )
        assertEquals("s1", published.snapshots["user"])
        assertNull("v2->v1 switch must clear representation entry in head", published.representations["user"])

        // Now verify CAS rejects if remote representation changed concurrently before publication
        val remote2 = FakeRemoteStore()
        val coordinator2 = SnapshotCommitCoordinator(remote2, "/remote")
        val logicalStore2 = PackageLogicalSnapshotStore(remote2, "/remote")
        remote2.files[coordinator2.headPath()] = Chain.serializeHead(v2Head).toByteArray(Charsets.UTF_8)
        remote2.files[logicalStore2.representationPath("rep-v2-old")] = "{}".toByteArray(Charsets.UTF_8)
        val concurrentHead = Chain.SnapshotHead(
            schemaVersion = 2,
            snapshots = mapOf("user" to "s0"),
            representations = mapOf("user" to "rep-v2-newer"),
        )
        remote2.customUploadHandler = { _, _, _ ->
            remote2.files[coordinator2.headPath()] = Chain.serializeHead(concurrentHead).toByteArray(Charsets.UTF_8)
            false
        }
        assertThrows(CheckpointHeadMismatchException::class.java) {
            coordinator2.commitFromCheckpoint(
                record = loaded.record,
                upload = SnapshotCommitCoordinator.UploadObject(obj, cpStore.partFilesMap(loaded), loaded.record.md5Text),
                compressedManifestFile = loaded.manifestFile,
                resumeGrant = SnapshotCommitCoordinator.ResumeGrant(objectId = obj.objectId, uploadedParts = emptySet()),
                publishHead = true,
            )
        }
    }

    @Test
    fun largePartPerFileSizeCeilingAtOriginOffsetZeroStillResplitsToDepth2() {
        val cpRoot = Files.createTempDirectory("cp-depth2-per-file-limit").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        // 16 KiB single part, minSubPartBytes = 1 KiB, maxSubPartsPerSplit = 4:
        // Genuine per-file size ceiling = 2.5 KiB (2560 B):
        // Depth 0 (16 KiB) stalls at 2.5 KiB -> clamped to maxSubPartsPerSplit=4 => 4 x 4 KiB (s00..s03).
        // Depth 1 s00 (4 KiB, originOffset=0) STILL > 2.5 KiB ceiling -> stalls at 2.5 KiB!
        // Must NOT falsely throw UploadFixedOffsetStallException; must resplit s00 to depth 2 (2 x 2 KiB) and succeed!
        val partBytes = ByteArray(16 * 1024) { (it % 251).toByte() }
        val partFile = File(staging, "user.tar.zst.part.aaa").apply { writeBytes(partBytes) }
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar.zst",
            md5 = md5(partBytes),
            totalSize = partBytes.size.toLong(),
            parts = listOf(Chain.ObjectPart(partFile.name, partFile.length())),
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "s1",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.tencent.mm",
            compressionType = "ZSTD",
            entries = listOf(Chain.SnapshotEntry("a.bin", Chain.EntryType.FILE, 10, 1, 384, 1000, 1000, contentSha256 = sha256("a"))),
            base = obj,
            ancestorIds = emptyList(),
        )
        val manifestFile = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (manifestSize, manifestSha) = cpStore.writeSpoolAndHash(manifestFile) { out ->
            ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
        }
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "dav",
                remotePath = "/remote",
                packageName = "com.tencent.mm",
                userId = 0,
                dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V1,
                createdAt = 1000L,
                updatedAt = 1000L,
                expiresAt = cpStore.defaultExpiresAt(1000L),
                snapshotId = "s1",
                expectedHeadId = null,
                compressionType = "ZSTD",
                sourceDataBytes = 10L,
                displayBytes = obj.totalSize,
                `object` = obj,
                md5Text = "${obj.md5}  user.tar.zst\n",
                manifestSha256 = manifestSha,
                manifestSize = manifestSize,
            ),
        )
        val remote = FakeRemoteStore()
        val coordinator = SnapshotCommitCoordinator(remote, "/remote")
        val perFileCeiling = 2560L
        remote.customUploadHandler = { localFile, remoteDir, _ ->
            if (localFile.length() > perFileCeiling) {
                throw UploadRepeatedStallException(
                    remotePath = "$remoteDir/${localFile.name}",
                    stalledAtBytes = perFileCeiling,
                    expectedBytes = localFile.length(),
                    repeatCount = 2,
                    message = "Simulated per-file size ceiling at $perFileCeiling",
                )
            }
            false
        }
        val loaded = cpStore.loadBySlotKey(slotKey)!!
        val resplitConfig = SnapshotCommitCoordinator.AdaptiveResplitConfig(
            maxResplitDepth = 2,
            minSubPartBytes = 1024L,
            maxSubPartBytes = 4096L,
            alignBytes = 512L,
            maxSubPartsPerSplit = 4,
            minMidStreamStallBytes = 512L,
        )
        val grant = SnapshotCommitCoordinator.ResumeGrant(
            objectId = obj.objectId,
            uploadedParts = emptySet(),
            onPartUploaded = { cpStore.markPartUploaded(slotKey, it) },
            onMd5Uploaded = { cpStore.markMd5Uploaded(slotKey) },
            adaptiveResplit = resplitConfig,
            onAdaptiveResplit = { oldPartName, targetSubPartBytes ->
                val res = cpStore.replacePartWithSubParts(slotKey, oldPartName, targetSubPartBytes, minFreeMarginBytes = 0L)
                SnapshotCommitCoordinator.AdaptiveResplitOutcome(
                    updatedObject = res.updatedObject,
                    updatedPartFiles = res.allPartFiles,
                    subParts = res.subParts,
                    updatedManifestFile = res.manifestFile,
                )
            },
        )
        val head = coordinator.commitFromCheckpoint(
            record = loaded.record,
            upload = SnapshotCommitCoordinator.UploadObject(obj, cpStore.partFilesMap(loaded), loaded.record.md5Text),
            compressedManifestFile = loaded.manifestFile,
            resumeGrant = grant,
            publishHead = true,
        )
        assertEquals("s1", head.snapshots["user"])
        val remoteManifest = coordinator.readManifest("s1")!!
        assertTrue("All uploaded sub-parts must be <= $perFileCeiling", remoteManifest.base.parts.all { it.size <= perFileCeiling })
        assertEquals(obj.totalSize, remoteManifest.base.totalSize)
        assertEquals(obj.md5, remoteManifest.base.md5)
    }

    @Test
    fun v2CheckpointRejectsMismatchedManifestChecksumText() {
        val cpRoot = Files.createTempDirectory("cp-v2-cksum").toFile().apply { deleteOnExit() }
        val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        val partBytes = ByteArray(1024) { 1 }
        val partFile = File(staging, "user.tar.zst.part.aaa").apply { writeBytes(partBytes) }
        val obj = Chain.SnapshotObject(
            objectId = "s1_delta",
            archiveName = "user.tar.zst",
            md5 = md5(partBytes),
            totalSize = partBytes.size.toLong(),
            parts = listOf(Chain.ObjectPart(partFile.name, partFile.length())),
        )
        val manifestFile = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
        val (manifestSize, manifestSha) = cpStore.writeSpoolAndHash(manifestFile) { out ->
            out.write("{}".toByteArray(Charsets.UTF_8))
        }
        val wrongChecksumText = PackageLogicalSnapshotStore.checksumText("0".repeat(64), "r1")
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "dav",
                remotePath = "/remote",
                packageName = "com.tencent.mm",
                userId = 0,
                dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V2,
                createdAt = 1000L,
                updatedAt = 1000L,
                expiresAt = cpStore.defaultExpiresAt(1000L),
                snapshotId = "s1",
                representationId = "r1",
                expectedHeadId = "s0",
                expectedRepresentationId = "r0",
                compressionType = "ZSTD",
                sourceDataBytes = 10L,
                displayBytes = obj.totalSize,
                `object` = obj,
                md5Text = "${obj.md5}  user.tar.zst\n",
                manifestSha256 = manifestSha,
                manifestSize = manifestSize,
                manifestChecksumText = wrongChecksumText,
            ),
        )
        assertNull(
            "v2 checkpoint with manifestChecksumText disagreeing with manifestSha256 must be rejected by isValidRecord",
            cpStore.loadBySlotKey(slotKey),
        )
    }

    @Test
    fun snapshotRemoteStoreDefaultWriteNewBytesStreamStrictWorksWithoutNioFiles() {
        val uploaded = linkedMapOf<String, ByteArray>()
        val store = object : SnapshotRemoteStore {
            override fun existsStrict(path: String): Boolean = path in uploaded
            override fun listEntriesStrict(dir: String): List<SnapshotRemoteStore.RemoteEntry>? = null
            override fun readTextStrict(path: String): String? = uploaded[path]?.toString(Charsets.UTF_8)
            override fun openInputStreamStrict(path: String): java.io.InputStream? = uploaded[path]?.inputStream()
            override fun writeNewTextStrict(path: String, text: String) {
                uploaded[path] = text.toByteArray(Charsets.UTF_8)
            }
            override fun replaceTextStrict(path: String, text: String) {
                uploaded[path] = text.toByteArray(Charsets.UTF_8)
            }
            override fun replaceTextIfMatchStrict(path: String, expectedPrevious: String?, newText: String) {
                uploaded[path] = newText.toByteArray(Charsets.UTF_8)
            }
            override fun uploadNewFileStrict(localFile: File, remoteDir: String, onUploading: (Long, Long) -> Unit) {
                val p = if (remoteDir.isEmpty()) localFile.name else "$remoteDir/${localFile.name}"
                uploaded[p] = localFile.readBytes()
            }
            override fun deleteFileStrict(path: String) {
                uploaded.remove(path)
            }
            override fun deleteDirRecursivelyStrict(dir: String) = Unit
            override fun mkdirsStrict(dir: String) = Unit
        }
        val payload = "hello-snapshot-stream-bytes".toByteArray(Charsets.UTF_8)
        store.writeNewBytesStreamStrict("/remote/snapshots/s1.json", "application/octet-stream") { out ->
            out.write(payload)
        }
        assertTrue(payload.contentEquals(uploaded["/remote/snapshots/s1.json"]!!))
    }

    @Test
    fun adaptiveResplitCleansDelayedMaterializedParentPartDuringSplitAndOnNextResume() {
        // 1. Unit check for supersededResplitParentNames helper (multi-part & single-file chains)
        assertEquals(
            setOf("user.tar.zst.part.aai.s01", "user.tar.zst.part.aai"),
            SnapshotCommitCoordinator.supersededResplitParentNames(
                archiveName = "user.tar.zst",
                expectedPartNames = setOf(
                    "user.tar.zst.part.aai.s00",
                    "user.tar.zst.part.aai.s01.s00",
                    "user.tar.zst.part.aai.s01.s01",
                    "user.tar.zst.part.aai.s01.s02",
                    "user.tar.zst.part.aai.s02",
                ),
            ),
        )
        assertEquals(
            setOf("user.tar.zst.part.s00", "user.tar.zst"),
            SnapshotCommitCoordinator.supersededResplitParentNames(
                archiveName = "user.tar.zst",
                expectedPartNames = setOf("user.tar.zst.part.s00.s00", "user.tar.zst.part.s00.s01", "user.tar.zst.part.s01"),
            ),
        )

        // 2. Same-run scenario: parent part materializes asynchronously DURING activeResplitHandler -> cleaned after resplit so verifyLayout passes
        run {
            val cpRoot = Files.createTempDirectory("cp-delayed-parent-samerun").toFile().apply { deleteOnExit() }
            val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
            val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
            val staging = cpStore.prepareFreshSlot(slotKey)
            val bytes = ByteArray(16 * 1024) { (it % 251).toByte() }
            val partFile = File(staging, "user.tar.zst.part.aai").apply { writeBytes(bytes) }
            val obj = Chain.SnapshotObject(
                objectId = "s1_base",
                archiveName = "user.tar.zst",
                md5 = md5(bytes),
                totalSize = bytes.size.toLong(),
                parts = listOf(Chain.ObjectPart(partFile.name, partFile.length())),
            )
            val manifest = Chain.SnapshotManifest(
                snapshotId = "s1",
                dataType = "user",
                createdAt = 1000L,
                archivePrefix = "com.tencent.mm",
                compressionType = "ZSTD",
                entries = listOf(Chain.SnapshotEntry("a.bin", Chain.EntryType.FILE, 100, 1, 384, 1000, 1000, contentSha256 = sha256("a"))),
                base = obj,
                ancestorIds = emptyList(),
            )
            val manifestFile = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
            val (mSize, mSha) = cpStore.writeSpoolAndHash(manifestFile) { out ->
                ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
            }
            cpStore.save(
                slotKey,
                SnapshotCheckpointStore.Record(
                    cloudName = "dav",
                    remotePath = "/remote",
                    packageName = "com.tencent.mm",
                    userId = 0,
                    dataType = "user",
                    mode = SnapshotCheckpointStore.MODE_V1,
                    createdAt = 1000L,
                    updatedAt = 1000L,
                    expiresAt = cpStore.defaultExpiresAt(1000L),
                    snapshotId = "s1",
                    expectedHeadId = null,
                    compressionType = "ZSTD",
                    sourceDataBytes = 100L,
                    displayBytes = obj.totalSize,
                    `object` = obj,
                    md5Text = "${obj.md5}  user.tar.zst\n",
                    manifestSha256 = mSha,
                    manifestSize = mSize,
                ),
            )
            val remote = FakeRemoteStore()
            val coordinator = SnapshotCommitCoordinator(remote, "/remote")
            val objDir = coordinator.objectDir(obj.objectId)
            remote.customUploadHandler = { localFile, remoteDir, _ ->
                if (localFile.name == partFile.name) {
                    throw UploadRepeatedStallException(
                        remotePath = "$remoteDir/${localFile.name}",
                        stalledAtBytes = 8 * 1024L,
                        expectedBytes = localFile.length(),
                        repeatCount = 2,
                        message = "stall before async flush",
                    )
                }
                false
            }
            val loaded = cpStore.loadBySlotKey(slotKey)!!
            val grant = SnapshotCommitCoordinator.ResumeGrant(
                objectId = obj.objectId,
                uploadedParts = emptySet(),
                onPartUploaded = { cpStore.markPartUploaded(slotKey, it) },
                onMd5Uploaded = { cpStore.markMd5Uploaded(slotKey) },
                adaptiveResplit = SnapshotCommitCoordinator.AdaptiveResplitConfig(
                    minSubPartBytes = 4 * 1024L,
                    maxSubPartBytes = 8 * 1024L,
                    alignBytes = 1024L,
                    minMidStreamStallBytes = 1024L,
                ),
                onAdaptiveResplit = { oldName, target ->
                    val res = cpStore.replacePartWithSubParts(slotKey, oldName, target, minFreeMarginBytes = 0L)
                    // Simulate OpenList asynchronously flushing the aborted parent part DURING the local split window
                    remote.files["$objDir/$oldName"] = bytes.copyOf(8 * 1024)
                    SnapshotCommitCoordinator.AdaptiveResplitOutcome(
                        updatedObject = res.updatedObject,
                        updatedPartFiles = res.allPartFiles,
                        subParts = res.subParts,
                        updatedManifestFile = res.manifestFile,
                    )
                },
            )
            coordinator.commitFromCheckpoint(
                record = loaded.record,
                upload = SnapshotCommitCoordinator.UploadObject(obj, cpStore.partFilesMap(loaded), loaded.record.md5Text),
                compressedManifestFile = loaded.manifestFile,
                resumeGrant = grant,
                publishHead = true,
            )
            assertFalse("Delayed parent part must be cleaned after resplit", "$objDir/${partFile.name}" in remote.files)
            assertNotNull(coordinator.readHead())
        }

        // 3. Next-run R2 resume scenario: superseded parent remnants on remote are cleaned, while truly unknown extra files are still rejected
        run {
            val cpRoot = Files.createTempDirectory("cp-delayed-parent-resume").toFile().apply { deleteOnExit() }
            val cpStore = SnapshotCheckpointStore(cpRoot, clockMs = { 5_000L })
            val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
            val staging = cpStore.prepareFreshSlot(slotKey)
            val s00Bytes = ByteArray(4 * 1024) { 1 }
            val s01s00Bytes = ByteArray(4 * 1024) { 2 }
            val s01s01Bytes = ByteArray(4 * 1024) { 3 }
            val s00 = File(staging, "user.tar.zst.part.aai.s00").apply { writeBytes(s00Bytes) }
            val s01s00 = File(staging, "user.tar.zst.part.aai.s01.s00").apply { writeBytes(s01s00Bytes) }
            val s01s01 = File(staging, "user.tar.zst.part.aai.s01.s01").apply { writeBytes(s01s01Bytes) }
            val obj = Chain.SnapshotObject(
                objectId = "s2_base",
                archiveName = "user.tar.zst",
                md5 = md5(s00Bytes + s01s00Bytes + s01s01Bytes),
                totalSize = s00.length() + s01s00.length() + s01s01.length(),
                parts = listOf(
                    Chain.ObjectPart(s00.name, s00.length()),
                    Chain.ObjectPart(s01s00.name, s01s00.length()),
                    Chain.ObjectPart(s01s01.name, s01s01.length()),
                ),
            )
            val manifest = Chain.SnapshotManifest(
                snapshotId = "s2",
                dataType = "user",
                createdAt = 1000L,
                archivePrefix = "com.tencent.mm",
                compressionType = "ZSTD",
                entries = listOf(Chain.SnapshotEntry("a.bin", Chain.EntryType.FILE, 100, 1, 384, 1000, 1000, contentSha256 = sha256("a"))),
                base = obj,
                ancestorIds = emptyList(),
            )
            val manifestFile = File(cpStore.slotDir(slotKey), SnapshotCheckpointStore.MANIFEST_SPOOL_NAME)
            val (mSize, mSha) = cpStore.writeSpoolAndHash(manifestFile) { out ->
                ManifestCompression.writeCompressedUtf8(out) { Chain.writeManifest(manifest, it) }
            }
            cpStore.save(
                slotKey,
                SnapshotCheckpointStore.Record(
                    cloudName = "dav",
                    remotePath = "/remote",
                    packageName = "com.tencent.mm",
                    userId = 0,
                    dataType = "user",
                    mode = SnapshotCheckpointStore.MODE_V1,
                    createdAt = 1000L,
                    updatedAt = 1000L,
                    expiresAt = cpStore.defaultExpiresAt(1000L),
                    snapshotId = "s2",
                    expectedHeadId = null,
                    compressionType = "ZSTD",
                    sourceDataBytes = 100L,
                    displayBytes = obj.totalSize,
                    `object` = obj,
                    md5Text = "${obj.md5}  user.tar.zst\n",
                    manifestSha256 = mSha,
                    manifestSize = mSize,
                    uploadedParts = setOf(s00.name, s01s00.name),
                ),
            )
            val loaded = cpStore.loadBySlotKey(slotKey)!!
            val remote = FakeRemoteStore()
            val coordinator = SnapshotCommitCoordinator(remote, "/remote")
            val objDir = coordinator.objectDir(obj.objectId)
            remote.mkdirsStrict(objDir)
            remote.files["$objDir/${s00.name}"] = s00Bytes
            remote.files["$objDir/${s01s00.name}"] = s01s00Bytes
            // Delayed-materialized superseded ancestors from prior interrupted run
            remote.files["$objDir/user.tar.zst.part.aai"] = ByteArray(1024) { 9 }
            remote.files["$objDir/user.tar.zst.part.aai.s01"] = ByteArray(512) { 8 }
            // Also verify truly unknown extra file is still strictly rejected first
            remote.files["$objDir/rogue_extra.bin"] = ByteArray(16) { 7 }

            val grant = SnapshotCommitCoordinator.ResumeGrant(
                objectId = obj.objectId,
                uploadedParts = loaded.record.uploadedParts,
                onPartUploaded = { cpStore.markPartUploaded(slotKey, it) },
                onMd5Uploaded = { cpStore.markMd5Uploaded(slotKey) },
            )
            val upload = SnapshotCommitCoordinator.UploadObject(obj, cpStore.partFilesMap(loaded), loaded.record.md5Text)
            assertThrows(SnapshotStoreException::class.java) {
                coordinator.commitFromCheckpoint(loaded.record, upload, loaded.manifestFile, grant, publishHead = true)
            }
            // Remove rogue file -> superseded parents are automatically cleaned and resume completes!
            remote.files.remove("$objDir/rogue_extra.bin")
            coordinator.commitFromCheckpoint(loaded.record, upload, loaded.manifestFile, grant, publishHead = true)
            assertFalse("$objDir/user.tar.zst.part.aai" in remote.files)
            assertFalse("$objDir/user.tar.zst.part.aai.s01" in remote.files)
            assertEquals("s2", coordinator.readHead()!!.snapshots["user"])
        }
    }

    @Test
    fun refreshExpirySlidesCheckpointTtlForwardForStagedResumeNearBoundary() {
        val cpRoot = Files.createTempDirectory("cp-refresh-expiry").toFile().apply { deleteOnExit() }
        var nowMs = 1_000L
        val cpStore = SnapshotCheckpointStore(cpRoot, ttlMs = 10_000L, clockMs = { nowMs })
        val slotKey = cpStore.slotKey("dav", "/remote", "com.tencent.mm", 0, "user")
        val staging = cpStore.prepareFreshSlot(slotKey)
        val bytes = ByteArray(1024) { 1 }
        val partFile = File(staging, "user.tar.zst.part.aaa").apply { writeBytes(bytes) }
        val obj = Chain.SnapshotObject(
            objectId = "s1_base",
            archiveName = "user.tar.zst",
            md5 = md5(bytes),
            totalSize = bytes.size.toLong(),
            parts = listOf(Chain.ObjectPart(partFile.name, partFile.length())),
        )
        cpStore.save(
            slotKey,
            SnapshotCheckpointStore.Record(
                cloudName = "dav",
                remotePath = "/remote",
                packageName = "com.tencent.mm",
                userId = 0,
                dataType = "user",
                mode = SnapshotCheckpointStore.MODE_V1,
                createdAt = nowMs,
                updatedAt = nowMs,
                expiresAt = cpStore.defaultExpiresAt(nowMs), // 11_000L
                snapshotId = "s1",
                expectedHeadId = null,
                compressionType = "ZSTD",
                sourceDataBytes = 1024L,
                displayBytes = 1024L,
                `object` = obj,
                md5Text = "${obj.md5}  user.tar.zst\n",
                manifestSha256 = sha256("m"),
                manifestSize = 10L,
                uploadedParts = setOf(partFile.name),
                md5Uploaded = true,
            ),
        )
        nowMs = 10_500L // right before expiry (11_000L)
        cpStore.refreshExpiry(slotKey)
        nowMs = 15_000L // past original 11_000L expiry, but within refreshed 20_500L
        assertFalse("Refreshed staged checkpoint must not be expired", slotKey in cpStore.findExpiredSlotKeys())
        assertEquals(20_500L, cpStore.loadBySlotKey(slotKey)!!.record.expiresAt)
    }
}
