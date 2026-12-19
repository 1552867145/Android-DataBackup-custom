package com.xayah.core.util

import org.junit.Assert.*
import org.junit.Test
import java.io.ByteArrayInputStream
import java.io.File
import java.io.IOException
import java.io.InputStream
import java.nio.file.Files
import java.security.MessageDigest
import com.xayah.core.util.FileSnapshotChainUtil as Chain
import com.xayah.core.util.PackageLogicalSnapshot as Logical

class PackageLogicalSnapshotStoreTest {
    private class FakeStore : SnapshotRemoteStore {
        val files = linkedMapOf<String, ByteArray>()
        val dirs = hashSetOf<String>()
        val reads = mutableListOf<String>()
        val ops = mutableListOf<String>()
        var failure: ((String) -> Boolean)? = null
        var afterReplace: ((String, String) -> Unit)? = null
        private fun parent(path: String) = path.substringBeforeLast('/', "")
        private fun check(op: String) { ops += op; if (failure?.invoke(op) == true) throw IOException("Injected $op") }
        override fun existsStrict(path: String): Boolean = path in files || path in dirs
        override fun listEntriesStrict(dir: String): List<SnapshotRemoteStore.RemoteEntry>? {
            check("list:$dir")
            if (dir !in dirs) return null
            return files.filterKeys { parent(it) == dir }.map { (path, bytes) -> SnapshotRemoteStore.RemoteEntry(path.substringAfterLast('/'), bytes.size.toLong(), false) } +
                dirs.filter { it != dir && parent(it) == dir }.map { SnapshotRemoteStore.RemoteEntry(it.substringAfterLast('/'), 0, true) }
        }
        override fun readTextStrict(path: String): String? { check("read:$path"); reads += path; return files[path]?.toString(Charsets.UTF_8) }
        override fun openInputStreamStrict(path: String): InputStream? { check("get:$path"); reads += path; return files[path]?.let(::ByteArrayInputStream) }
        override fun writeNewTextStrict(path: String, text: String) { check("write:$path"); if (existsStrict(path)) throw IOException("Exists"); mkdirsStrict(parent(path)); files[path] = text.toByteArray(Charsets.UTF_8) }
        override fun uploadNewFileStrict(localFile: File, remoteDir: String, onUploading: (Long, Long) -> Unit) {
            val path = "$remoteDir/${localFile.name}"; check("upload:$path"); if (existsStrict(path)) throw IOException("Exists")
            mkdirsStrict(remoteDir); files[path] = localFile.readBytes(); onUploading(localFile.length(), localFile.length())
        }
        override fun replaceTextStrict(path: String, text: String) { check("replace:$path"); mkdirsStrict(parent(path)); files[path] = text.toByteArray(Charsets.UTF_8); afterReplace?.invoke(path, text) }
        override fun deleteFileStrict(path: String) { check("delete:$path"); error("Deletion forbidden") }
        override fun deleteDirRecursivelyStrict(dir: String) { check("deleteDir:$dir"); error("Deletion forbidden") }
        override fun mkdirsStrict(dir: String) { var current = dir; while (current.isNotEmpty()) { dirs += current; current = parent(current) } }
    }
    private fun hash(text: String, algorithm: String) = MessageDigest.getInstance(algorithm).digest(text.toByteArray()).joinToString("") { "%02x".format(it.toInt() and 255) }
    private fun file(path: String, bytes: String = "old", inode: Long = 1) = Chain.SnapshotEntry(path, Chain.EntryType.FILE,
        bytes.toByteArray().size.toLong(), 1, 384, 10001, 10001, contentSha256 = hash(bytes, "SHA-256"), dev = 1, inode = inode)
    private fun objectFor(id: String, content: String) = Chain.SnapshotObject(id, "$id.tar", hash(content, "MD5"), content.toByteArray().size.toLong(),
        listOf(Chain.ObjectPart("$id.tar", content.toByteArray().size.toLong())))
    private fun localFile(name: String, content: String) = File(Files.createTempDirectory("logical-store").toFile().apply { deleteOnExit() }, name).apply { writeText(content); deleteOnExit() }
    private data class Fixture(val fake: FakeStore, val logical: PackageLogicalSnapshotStore, val previous: Logical.Build, val head: Chain.SnapshotHead)
    private fun fixture(): Fixture {
        val fake = FakeStore()
        val object0 = objectFor("old", "old")
        val base = Chain.SnapshotManifest(snapshotId = "s0", dataType = "user", createdAt = 1000, archivePrefix = "com.test", compressionType = "TAR",
            entries = listOf(file("a")), base = object0, ancestorIds = emptyList())
        val legacy = SnapshotCommitCoordinator(fake, "/remote")
        val local = localFile("old.tar", "old")
        legacy.commit(base, mapOf("old" to SnapshotCommitCoordinator.UploadObject(object0, mapOf(local.name to local), object0.md5)))
        val build = Logical.flatten(base, "r0") { null }
        val store = PackageLogicalSnapshotStore(fake, "/remote")
        for (ref in build.manifest.catalogs) fake.writeNewTextStrict(store.catalogPath(ref), Logical.serializeCatalog(build.memberCatalogs.getValue(ref.objectId)))
        val text = Logical.serializeManifest(build.manifest)
        fake.writeNewTextStrict(store.representationPath("r0"), text)
        fake.writeNewTextStrict(store.checksumPath("r0"), PackageLogicalSnapshotStore.checksumText(PackageLogicalSnapshotStore.sha256(text), "r0"))
        val head = Chain.SnapshotHead(2, mapOf("user" to "s0"), mapOf("user" to "r0"))
        fake.replaceTextStrict(legacy.headPath(), Chain.serializeHead(head))
        fake.ops.clear(); fake.reads.clear()
        return Fixture(fake, store, build, head)
    }
    private fun changed(f: Fixture): Pair<Logical.Build, Map<String, SnapshotCommitCoordinator.UploadObject>> {
        val object1 = objectFor("new", "new")
        val entry = file("a", "new")
        val catalog = Logical.MemberCatalog(objectId = object1.objectId, members = listOf(SnapshotTar.Member(entry.path, entry.size, entry.contentSha256!!, null)))
        val build = Logical.advance(f.previous.manifest, listOf(entry), "s1", "r1", 2000, object1, catalog)
        val local = localFile("new.tar", "new")
        return build to mapOf(object1.objectId to SnapshotCommitCoordinator.UploadObject(object1, mapOf(local.name to local), object1.md5))
    }
    private fun rejected(block: () -> Unit) { assertTrue(runCatching(block).isFailure) }
    private fun oldIsUsable(f: Fixture) {
        assertEquals(f.head, SnapshotCommitCoordinator(f.fake, "/remote").readHead())
        assertEquals(f.previous.manifest, f.logical.readRepresentation("r0"))
        Logical.replayPlan(f.previous.manifest) { f.logical.readCatalog(it) }
        SnapshotCommitCoordinator(f.fake, "/remote").verifyObjectRemote(f.previous.manifest.objects.single(), "TAR")
    }

    @Test fun headV1AndV2AreStrictAndBackwardCompatible() {
        val old = Chain.SnapshotHead(snapshots = mapOf("user" to "s0"))
        assertEquals("{\"schemaVersion\":1,\"snapshots\":{\"user\":\"s0\"}}", Chain.serializeHead(old))
        assertEquals(old, Chain.parseHead(Chain.serializeHead(old)))
        val logical = Chain.SnapshotHead(2, old.snapshots, mapOf("user" to "r0"))
        assertEquals(logical, Chain.parseHead(Chain.serializeHead(logical)))
        listOf("{\"schemaVersion\":2,\"snapshots\":{}}", "{\"schemaVersion\":1,\"snapshots\":{},\"unknown\":1}",
            "{\"schemaVersion\":1,\"schemaVersion\":1,\"snapshots\":{}}", "{\"schemaVersion\":1.0,\"snapshots\":{}}",
            "{\"schemaVersion\":1e0,\"snapshots\":{}}", "{\"schemaVersion\":2147483648,\"snapshots\":{}}",
            "{\"schemaVersion\":1,\"snapshots\":{\"user\":\"s0\",\"user\":\"s1\"}}",
            "{\"schemaVersion\":1,\"snapshots\":{}}{}", "{\"schemaVersion\":2,\"snapshots\":{},\"representations\":{\"user\":\"r0\"}}",
            "{\"schemaVersion\":1,\"snapshots\":{\"user\":\"s0\"},\"representations\":{\"user\":\"r0\"}}").forEach { assertNull(it, Chain.parseHead(it)) }
    }

    @Test fun metadataCheckUsesOnlyListsAndPreservesOldGetBudget() {
        val f = fixture()
        f.logical.verifyBackupMetadata(f.previous.manifest)
        assertTrue(f.fake.reads.isEmpty())
        assertTrue(f.fake.ops.all { it.startsWith("list:") })
        val read = f.logical.readRepresentation("r0")
        assertEquals(f.previous.manifest, read)
        assertEquals(setOf(f.logical.representationPath("r0"), f.logical.checksumPath("r0")), f.fake.reads.toSet())
    }

    @Test fun readsRejectMissingChecksumCorruptManifestCatalogAndInvalidReference() {
        val f = fixture()
        val checksum = f.fake.files.remove(f.logical.checksumPath("r0"))!!
        rejected { f.logical.readRepresentation("r0") }
        f.fake.files[f.logical.checksumPath("r0")] = checksum
        f.fake.files[f.logical.representationPath("r0")] = "{}".toByteArray()
        rejected { f.logical.readRepresentation("r0") }
        val ref = f.previous.manifest.catalogs.single()
        assertNotNull(f.logical.readCatalog(ref))
        f.fake.files[f.logical.catalogPath(ref)] = "{}".toByteArray()
        rejected { f.logical.readCatalog(ref) }
        rejected { f.logical.readCatalog(ref.copy(path = "../escape")) }
        assertNull(f.logical.readRepresentation("absent"))
    }

    @Test fun newObjectsCatalogManifestChecksumAreVerifiedBeforeHead() {
        val f = fixture()
        val (build, uploads) = changed(f)
        val head = f.logical.commitAdvance(build, uploads, f.head, f.previous.manifest)
        assertEquals("s1", head.snapshots["user"])
        assertEquals("r1", head.representations["user"])
        assertEquals(build.manifest, f.logical.readRepresentation("r1"))
        val publish = f.fake.ops.indexOf("replace:/remote/.incremental-head.json")
        val checksumGet = f.fake.ops.indexOf("read:/remote/representations/r1.sha256")
        assertTrue(checksumGet in 0 until publish)
        assertTrue(f.fake.ops.indexOf("get:${f.logical.catalogPath(build.manifest.catalogs.single())}") in 0 until publish)
        assertTrue(f.fake.ops.none { it.startsWith("delete") })
        assertTrue(f.fake.reads.none { it.startsWith("/remote/objects/") || it == f.logical.catalogPath(f.previous.manifest.catalogs.single()) })
        assertTrue(f.fake.files.containsKey("/remote/snapshots/s0.json"))
        assertNotNull(f.logical.readRepresentation("r0"))
    }

    @Test fun metadataOnlyAdvanceIsIdempotentWithoutArchiveOrCatalogGet() {
        val f = fixture()
        val entries = listOf(file("renamed").copy(mode = 511, uid = 123, gid = 456))
        val build = Logical.advance(f.previous.manifest, entries, "s1", "r1", 2000, null, null)
        val head = f.logical.commitAdvance(build, emptyMap(), f.head, f.previous.manifest)
        assertTrue(f.fake.ops.none { it.startsWith("upload:") || it.startsWith("delete") })
        assertTrue(f.fake.reads.none { "/members/" in it || "/objects/" in it })
        f.fake.ops.clear(); f.fake.reads.clear()
        assertEquals(head, f.logical.commitAdvance(build, emptyMap(), f.head, f.previous.manifest))
        assertTrue(f.fake.ops.none { it.startsWith("write:") || it.startsWith("replace:") || it.startsWith("upload:") })
    }

    @Test fun failureWhileUploadingLeavesOldHeadAndObjectsUsable() {
        val f = fixture()
        val (build, uploads) = changed(f)
        f.fake.failure = { it.startsWith("upload:") }
        rejected { f.logical.commitAdvance(build, uploads, f.head, f.previous.manifest) }
        f.fake.failure = null
        oldIsUsable(f)
        assertFalse(f.fake.files.containsKey(f.logical.representationPath("r1")))
        assertTrue(f.fake.ops.none { it.startsWith("delete") })
    }

    @Test fun splitUploadPartialSuccessIsNotDeletedOrCommittedOnRetry() {
        val f = fixture()
        val a = localFile("split.tar.part.aa", "ne")
        val b = localFile("split.tar.part.bb", "w")
        val obj = Chain.SnapshotObject("split", "split.tar", hash("new", "MD5"), 3,
            listOf(Chain.ObjectPart(a.name, 2), Chain.ObjectPart(b.name, 1)))
        val entry = file("a", "new")
        val catalog = Logical.MemberCatalog(objectId = obj.objectId, members = listOf(SnapshotTar.Member("a", 3, entry.contentSha256!!, null)))
        val build = Logical.advance(f.previous.manifest, listOf(entry), "s1", "r1", 2000, obj, catalog)
        val uploads = mapOf(obj.objectId to SnapshotCommitCoordinator.UploadObject(obj, mapOf(a.name to a, b.name to b), obj.md5))
        f.fake.failure = { it == "upload:/remote/objects/split/${b.name}" }
        rejected { f.logical.commitAdvance(build, uploads, f.head, f.previous.manifest) }
        f.fake.failure = null
        assertTrue(f.fake.files.containsKey("/remote/objects/split/${a.name}"))
        assertFalse(f.fake.files.containsKey("/remote/objects/split/${b.name}"))
        rejected { f.logical.commitAdvance(build, uploads, f.head, f.previous.manifest) }
        oldIsUsable(f)
        assertTrue(f.fake.ops.none { it.startsWith("delete") || it.startsWith("replace:") })
    }

    @Test fun postHeadLayoutFailureRollsBackWithoutDeletingNewOrOldObjects() {
        val f = fixture()
        val (build, uploads) = changed(f)
        var published = false
        var failed = false
        f.fake.afterReplace = { _, text -> if (text.contains("r1")) published = true }
        f.fake.failure = { op ->
            if (published && !failed && op == "list:/remote/representations") { failed = true; true } else false
        }
        rejected { f.logical.commitAdvance(build, uploads, f.head, f.previous.manifest) }
        f.fake.failure = null
        oldIsUsable(f)
        assertTrue(f.fake.files.containsKey("/remote/objects/new/new.tar"))
        assertTrue(f.fake.ops.none { it.startsWith("delete") })
    }

    @Test fun failureBeforeHeadLeavesVerifiedNewMetadataAsOrphansAndRetryReusesIt() {
        val f = fixture()
        val (build, uploads) = changed(f)
        rejected { f.logical.commitAdvance(build, uploads, f.head, f.previous.manifest) { if (it.startsWith("Verified representation")) throw IOException("Killed before head") } }
        oldIsUsable(f)
        assertEquals(build.manifest, f.logical.readRepresentation("r1"))
        f.fake.ops.clear()
        val head = f.logical.commitAdvance(build, uploads, f.head, f.previous.manifest)
        assertEquals("r1", head.representations["user"])
        assertTrue(f.fake.ops.none { it.startsWith("upload:") || it.startsWith("write:") || it.startsWith("delete") })
    }

    @Test fun postHeadReadBackFailureRollsBackOldHeadAndPreservesEverything() {
        val f = fixture()
        val (build, uploads) = changed(f)
        var corrupted = false
        f.fake.afterReplace = { path, text ->
            if (!corrupted && text.contains("r1")) { corrupted = true; f.fake.files[path] = "{}".toByteArray() }
        }
        rejected { f.logical.commitAdvance(build, uploads, f.head, f.previous.manifest) }
        oldIsUsable(f)
        assertEquals(build.manifest, f.logical.readRepresentation("r1"))
        assertEquals(2, f.fake.ops.count { it.startsWith("replace:") })
    }

    @Test fun catalogUploadOrReadBackFailureDoesNotPublishHead() {
        listOf("write:/remote/members/", "get:/remote/members/").forEach { prefix ->
            val f = fixture()
            val (build, uploads) = changed(f)
            f.fake.failure = { it.startsWith(prefix) }
            rejected { f.logical.commitAdvance(build, uploads, f.head, f.previous.manifest) }
            f.fake.failure = null
            oldIsUsable(f)
            assertTrue(f.fake.ops.none { it.startsWith("replace:") })
        }
    }

    @Test fun forgedOldSourceAndChangedHeadAreRejectedWithoutPublication() {
        val f = fixture()
        val build = Logical.advance(f.previous.manifest, listOf(file("renamed")), "s1", "r1", 2000, null, null)
        rejected { f.logical.commitAdvance(build.copy(manifest = build.manifest.copy(sources = listOf(build.manifest.sources.single().copy(memberIndex = 99)))), emptyMap(), f.head, f.previous.manifest) }
        assertTrue(f.fake.ops.none { it.startsWith("write:") || it.startsWith("replace:") || it.startsWith("upload:") })
        val otherHead = f.head.copy(representations = mapOf("user" to "unexpected"))
        f.fake.replaceTextStrict("/remote/.incremental-head.json", Chain.serializeHead(otherHead))
        f.fake.ops.clear()
        rejected { f.logical.commitAdvance(build, emptyMap(), f.head, f.previous.manifest) }
        assertTrue(f.fake.ops.none { it.startsWith("write:") || it.startsWith("replace:") || it.startsWith("upload:") })
    }

    @Test fun weeklyAuditReadsV2ActiveSnapshotAndEachSharedObjectOnce() {
        val f = fixture()
        val build = Logical.advance(f.previous.manifest, listOf(file("renamed")), "s1", "r1", 2000, null, null)
        f.logical.commitAdvance(build, emptyMap(), f.head, f.previous.manifest)
        f.fake.reads.clear()
        assertEquals(3, SnapshotCommitCoordinator(f.fake, "/remote").verifyHistory())
        assertEquals(1, f.fake.reads.count { it == "/remote/objects/old/old.tar" })
        assertFalse(f.fake.files.containsKey("/remote/snapshots/s1.json"))
        f.fake.files["/remote/objects/old/old.tar"] = "bad".toByteArray()
        rejected { SnapshotCommitCoordinator(f.fake, "/remote").verifyHistory() }
    }

    @Test fun v1CommitRemovesOnlyItsOwnRepresentationAndLegacyGcRefusesV2() {
        val f = fixture()
        val head = f.head.copy(snapshots = f.head.snapshots + ("data" to "d0"), representations = f.head.representations + ("data" to "dr0"))
        f.fake.replaceTextStrict("/remote/.incremental-head.json", Chain.serializeHead(head))
        val legacy = SnapshotCommitCoordinator(f.fake, "/remote")
        val base = legacy.readManifest("s0")!!
        val next = base.copy(snapshotId = "s1", parentSnapshotId = "s0", ancestorIds = listOf("s0"), deltaSteps = listOf(Chain.DeltaStep(1)))
        val result = legacy.commit(next, emptyMap(), previous = base)
        assertEquals(mapOf("data" to "dr0"), result.representations)
        assertEquals("d0", result.snapshots["data"])
        f.fake.ops.clear()
        rejected { SnapshotGarbageCollector(f.fake, "/remote").collect() }
        assertTrue(f.fake.ops.none { it.startsWith("delete") })
    }
}
