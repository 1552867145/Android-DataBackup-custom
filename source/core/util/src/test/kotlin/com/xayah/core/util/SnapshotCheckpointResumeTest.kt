package com.xayah.core.util

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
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
import java.nio.file.Files
import java.security.MessageDigest
import com.xayah.core.util.FileSnapshotChainUtil as Chain
import com.xayah.core.util.PackageLogicalSnapshot as Logical

class SnapshotCheckpointResumeTest {

    private class FakeRemoteStore : SnapshotRemoteStore {
        val files = linkedMapOf<String, ByteArray>()
        val dirs = linkedSetOf<String>()
        val ops = mutableListOf<String>()
        var failUpload: ((String) -> Boolean)? = null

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
            val p = "${norm(remoteDir)}/${localFile.name}"
            if (p in files) throw IOException("already exists: $p")
            mkdirsStrict(remoteDir)
            ops += "upload:$p"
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
}
