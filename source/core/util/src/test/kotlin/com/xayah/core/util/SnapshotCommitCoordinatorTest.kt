package com.xayah.core.util

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Test
import java.io.ByteArrayInputStream
import java.io.File
import java.io.IOException
import java.io.InputStream
import java.io.Writer
import java.nio.file.Files
import java.security.MessageDigest

class SnapshotCommitCoordinatorTest {
    private open class FakeStore : SnapshotRemoteStore {
        val files = mutableMapOf<String, ByteArray>()
        val dirs = mutableSetOf<String>()
        val ops = mutableListOf<String>()
        val reads = mutableListOf<String>()
        var failOn: ((String) -> Boolean)? = null
        var afterReplace: ((String, String) -> Unit)? = null

        private fun norm(path: String) = path.trimEnd('/')
        private fun parent(path: String): String {
            val p = norm(path)
            val idx = p.lastIndexOf('/')
            return if (idx <= 0) "" else p.substring(0, idx)
        }
        private fun check(op: String) {
            ops += op
            if (failOn?.invoke(op) == true) throw IOException("injected failure: $op")
        }
        override fun existsStrict(path: String): Boolean = norm(path) in files || norm(path) in dirs
        override fun listEntriesStrict(dir: String): List<SnapshotRemoteStore.RemoteEntry>? {
            val d = norm(dir)
            if (d !in dirs) return null
            val out = mutableListOf<SnapshotRemoteStore.RemoteEntry>()
            files.keys.filter { parent(it) == d }.forEach { out += SnapshotRemoteStore.RemoteEntry(it.substringAfterLast('/'), files.getValue(it).size.toLong(), false) }
            dirs.filter { it != d && parent(it) == d }.forEach { out += SnapshotRemoteStore.RemoteEntry(it.substringAfterLast('/'), -1L, true) }
            return out
        }
        override fun readTextStrict(path: String): String? = files[norm(path)]?.also { reads += path }?.toString(Charsets.UTF_8)
        override fun openInputStreamStrict(path: String): InputStream? =
            files[norm(path)]?.let { reads += path; ByteArrayInputStream(it) }
        override fun writeNewBytesStreamStrict(
            path: String,
            contentType: String,
            producer: (java.io.OutputStream) -> Unit,
        ) {
            val out = java.io.ByteArrayOutputStream()
            producer(out)
            val p = norm(path)
            if (existsStrict(p)) throw IOException("already exists: $p")
            mkdirsStrict(parent(p))
            check("write:$p")
            files[p] = out.toByteArray()
        }

        override fun writeNewTextStrict(path: String, text: String) {
            val p = norm(path)
            if (existsStrict(p)) throw IOException("already exists: $p")
            mkdirsStrict(parent(p))
            check("write:$p")
            files[p] = text.toByteArray(Charsets.UTF_8)
        }
        override fun uploadNewFileStrict(localFile: File, remoteDir: String, onUploading: (Long, Long) -> Unit) {
            val remotePath = "${norm(remoteDir)}/${localFile.name}"
            if (existsStrict(remotePath)) throw IOException("already exists: $remotePath")
            mkdirsStrict(remoteDir)
            check("upload:$remotePath")
            files[remotePath] = localFile.readBytes()
            onUploading(localFile.length(), localFile.length())
        }
        override fun replaceTextStrict(path: String, text: String) {
            val p = norm(path)
            check("replace:$p")
            mkdirsStrict(parent(p))
            files[p] = text.toByteArray(Charsets.UTF_8)
            afterReplace?.invoke(p, text)
        }
        override fun deleteFileStrict(path: String) {
            check("delete:$path")
            files.remove(norm(path))
        }
        override fun deleteDirRecursivelyStrict(dir: String) {
            val d = norm(dir)
            check("deleteDir:$d")
            files.keys.removeIf { it == d || it.startsWith("$d/") }
            dirs.removeIf { it == d || it.startsWith("$d/") }
        }
        override fun mkdirsStrict(dir: String) {
            var cur = norm(dir)
            if (cur.isEmpty()) return
            while (cur.isNotEmpty()) {
                dirs += cur
                cur = parent(cur)
            }
            ops += "mkdir:${norm(dir)}"
        }
    }

    @Test fun failedHeadReadbackRestoresOldHeadWithoutDeletingEitherChain() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val file = tempFile("old.tar", "old")
        val base = obj("old", file.name, file.name to file)
        val previous = manifest("s0", base)
        coordinator.commit(previous, mapOf(base.objectId to SnapshotCommitCoordinator.UploadObject(base, mapOf(file.name to file), base.md5)))
        val oldHead = coordinator.readHead()
        store.afterReplace = { path, text -> if (text.contains("s1")) store.files[path] = "{}".toByteArray() }
        val next = manifest("s1", base, listOf(FileSnapshotChainUtil.DeltaStep(1)), "s0").copy(ancestorIds = listOf("s0"))
        assertTrue(runCatching { coordinator.commit(next, emptyMap(), previous = previous) }.isFailure)
        assertEquals(oldHead, coordinator.readHead())
        assertNotNull(coordinator.readManifest("s1"))
        assertEquals(file.length(), coordinator.verifyHistory())
        assertTrue(store.ops.none { it.startsWith("delete") })
    }

    @Test fun interruptedManifestWriterCannotPublishHeadAndOldChainRemainsReadable() {
        val backing = FakeStore()
        var interruptWriter = false
        val streamPaths = mutableListOf<String>()
        val store = object : SnapshotRemoteStore by backing {
            override fun writeNewBytesStreamStrict(
                path: String,
                contentType: String,
                producer: (java.io.OutputStream) -> Unit,
            ) {
                streamPaths += path
                if (!interruptWriter) return backing.writeNewBytesStreamStrict(path, contentType, producer)
                producer(object : java.io.OutputStream() {
                    private var written = 0
                    override fun write(b: Int) = write(byteArrayOf(b.toByte()), 0, 1)
                    override fun write(b: ByteArray, off: Int, len: Int) {
                        written += len
                        if (written >= 50) throw IOException("injected manifest file write failure")
                    }
                })
                fail("expected the producer to exceed the failure threshold")
            }
        }
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val file = tempFile("base.tar", "old")
        val base = obj("base", file.name, file.name to file)
        val previous = manifest("s0", base)
        coordinator.commit(previous, mapOf(base.objectId to SnapshotCommitCoordinator.UploadObject(base, mapOf(file.name to file), base.md5)))
        val oldHead = coordinator.readHead()
        val next = manifest("s1", base, listOf(FileSnapshotChainUtil.DeltaStep(1)), "s0",
            (0 until 30).map { entry("pkg/file-$it") }).copy(ancestorIds = listOf("s0"))
        interruptWriter = true
        val failure = runCatching { coordinator.commit(next, emptyMap(), previous = previous) }.exceptionOrNull()
        // Gson wraps a Writer IOException in JsonIOException; the injected cause must survive.
        val writerFailure = generateSequence(failure) { it.cause }.filterIsInstance<IOException>().firstOrNull()
        assertEquals("injected manifest file write failure", writerFailure?.message)
        assertEquals(oldHead, coordinator.readHead())
        assertEquals(previous, coordinator.readManifest("s0"))
        assertNull(coordinator.readManifest("s1"))
        coordinator.verifyObjectRemote(base, "TAR")
        assertEquals(listOf("/remote/snapshots/s0.json", "/remote/snapshots/s1.json"), streamPaths)
    }

    @Test fun compensationNeverOverwritesAnUnrelatedValidHead() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val previous = FileSnapshotChainUtil.SnapshotHead(snapshots = mapOf("user" to "s0"))
        val attempted = previous.copy(snapshots = mapOf("user" to "s1"))
        val thirdParty = previous.copy(snapshots = mapOf("user" to "s2"))
        store.files[coordinator.headPath()] = FileSnapshotChainUtil.serializeHead(thirdParty).toByteArray()
        assertTrue(runCatching { coordinator.rollbackHeadIfSafe(attempted, previous) {} }.isFailure)
        assertEquals(thirdParty, coordinator.readHead())
        assertTrue(store.ops.none { it.startsWith("replace:") || it.startsWith("delete") })
    }

    private fun md5Of(vararg files: File): String {
        val digest = MessageDigest.getInstance("MD5")
        files.forEach { digest.update(it.readBytes()) }
        return digest.digest().joinToString("") { "%02x".format(it) }
    }

    private fun tempFile(name: String, content: String): File {
        val dir = Files.createTempDirectory("snapshot-commit-test").toFile().apply { deleteOnExit() }
        return File(dir, name).apply { writeText(content); deleteOnExit() }
    }

    private fun obj(id: String, archiveName: String, vararg parts: Pair<String, File>): FileSnapshotChainUtil.SnapshotObject {
        val md5 = md5Of(*parts.map { it.second }.toTypedArray())
        val total = parts.sumOf { it.second.length() }
        return FileSnapshotChainUtil.SnapshotObject(
            objectId = id,
            archiveName = archiveName,
            md5 = md5,
            totalSize = total,
            parts = parts.map { FileSnapshotChainUtil.ObjectPart(it.first, it.second.length()) },
        )
    }

    private fun manifest(
        id: String,
        base: FileSnapshotChainUtil.SnapshotObject,
        steps: List<FileSnapshotChainUtil.DeltaStep> = emptyList(),
        parent: String? = null,
        entries: List<FileSnapshotChainUtil.SnapshotEntry> = listOf(entry("pkg/a")),
    ) = FileSnapshotChainUtil.SnapshotManifest(
        snapshotId = id,
        dataType = "user",
        createdAt = 1000L,
        parentSnapshotId = parent,
        archivePrefix = "apps/pkg/user",
        compressionType = "TAR",
        base = base,
        deltaSteps = steps,
        entries = entries,
    )

    private fun entry(path: String) = FileSnapshotChainUtil.SnapshotEntry(
        path = path,
        type = FileSnapshotChainUtil.EntryType.FILE,
        size = 1,
        mtime = 1,
        mode = 0x1A4,
        uid = 1000,
        gid = 1000,
        contentSha256 = "a".repeat(64),
        dev = 1,
        inode = 1,
    )

    @Test
    fun `commit uploads parts sidecar manifest then head in order`() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val p1 = tempFile("user.tar.part.aa", "hello")
        val p2 = tempFile("user.tar.part.bb", "world")
        val object0 = obj("s1_base", "user.tar", p1.name to p1, p2.name to p2)
        val m = manifest("s1", object0)
        val upload = SnapshotCommitCoordinator.UploadObject(object0, mapOf(p1.name to p1, p2.name to p2), "${object0.md5}  user.tar\n")

        val head = coordinator.commit(m, mapOf("s1_base" to upload))

        assertEquals("s1", head.snapshots["user"])
        val remoteOps = store.ops.filter { it.startsWith("upload:") || it.startsWith("write:") || it.startsWith("replace:") }
        assertEquals(
            listOf(
                "upload:/remote/objects/s1_base/${p1.name}",
                "upload:/remote/objects/s1_base/${p2.name}",
                "write:/remote/objects/s1_base/user.tar.md5",
                "write:/remote/snapshots/s1.json",
                "replace:/remote/.incremental-head.json",
            ),
            remoteOps,
        )
        assertNotNull(coordinator.readHead())
        assertEquals("s1", coordinator.readManifest("s1")?.snapshotId)
        coordinator.verifyChainObjects(m)
    }

    @Test
    fun `failure before head keeps old head and old snapshot verifiable`() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val p1 = tempFile("user.tar", "old")
        val o1 = obj("s1_base", "user.tar", p1.name to p1)
        val m1 = manifest("s1", o1)
        coordinator.commit(m1, mapOf("s1_base" to SnapshotCommitCoordinator.UploadObject(o1, mapOf(p1.name to p1), "${o1.md5}\n")))

        val p2 = tempFile("delta.tar", "new")
        val o2 = obj("s2_delta", "delta.tar", p2.name to p2)
        val m2 = manifest("s2", o1, listOf(FileSnapshotChainUtil.DeltaStep(1, o2, emptyList(), emptyList())), parent = "s1")
        store.failOn = { it.startsWith("replace:") }

        try {
            coordinator.commit(
                m2,
                mapOf("s2_delta" to SnapshotCommitCoordinator.UploadObject(o2, mapOf(p2.name to p2), "${o2.md5}\n")),
            )
            fail("expected commit failure")
        } catch (_: IOException) {
        }

        assertEquals("s1", coordinator.readHead()?.snapshots?.get("user"))
        coordinator.verifyChainObjects(m1)
        assertNotNull(store.files["/remote/snapshots/s2.json"])
    }

    @Test
    fun `failure while uploading part does not write manifest or head`() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val p1 = tempFile("user.tar.part.aa", "one")
        val p2 = tempFile("user.tar.part.bb", "two")
        val o = obj("s1_base", "user.tar", p1.name to p1, p2.name to p2)
        val m = manifest("s1", o)
        store.failOn = { it.contains("/${p2.name}") }

        try {
            coordinator.commit(m, mapOf("s1_base" to SnapshotCommitCoordinator.UploadObject(o, mapOf(p1.name to p1, p2.name to p2), "${o.md5}\n")))
            fail("expected failure")
        } catch (_: IOException) {
        }

        assertNull(coordinator.readHead())
        assertFalse(store.files.keys.any { it.contains("/snapshots/") })
    }

    @Test
    fun `referenced object with extra file is rejected and never overwritten`() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val p = tempFile("user.tar", "data")
        val o = obj("s1_base", "user.tar", p.name to p)
        val upload = SnapshotCommitCoordinator.UploadObject(o, mapOf(p.name to p), "${o.md5}\n")
        coordinator.commit(manifest("s1", o), mapOf("s1_base" to upload))
        val dir = "/remote/objects/s1_base"
        store.files["$dir/extra"] = byteArrayOf(1)
        store.ops.clear()

        try {
            coordinator.commit(manifest("s2", o, parent = "s1"), mapOf("s1_base" to upload))
            fail("expected failure")
        } catch (_: SnapshotStoreException) {
        }

        assertTrue(store.ops.none { it.startsWith("upload:") || it.startsWith("write:") || it.startsWith("replace:") })
        assertTrue(store.files.containsKey("$dir/extra"))
        assertEquals("s1", coordinator.readHead()?.snapshots?.get("user"))
    }

    @Test
    fun `unreferenced existing object is rejected without deleting remote data`() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val p1 = tempFile("user.tar.part.aa", "one")
        val p2 = tempFile("user.tar.part.bb", "two")
        val o = obj("s1_base", "user.tar", p1.name to p1, p2.name to p2)
        val dir = "/remote/objects/s1_base"
        store.mkdirsStrict(dir)
        store.files["$dir/${p1.name}"] = "one".toByteArray()
        store.ops.clear()

        try {
            coordinator.commit(
                manifest("s1", o),
                mapOf("s1_base" to SnapshotCommitCoordinator.UploadObject(o, mapOf(p1.name to p1, p2.name to p2), "${o.md5}\n")),
            )
            fail("expected existing unreferenced object failure")
        } catch (e: SnapshotStoreException) {
            assertTrue(e.message.orEmpty().contains("Unreferenced remote object"))
        }

        assertNull(coordinator.readHead())
        assertTrue(store.ops.none { it.startsWith("delete") || it.startsWith("upload:") || it.startsWith("write:") || it.startsWith("replace:") })
        assertEquals("one".toByteArray().toList(), store.files.getValue("$dir/${p1.name}").toList())
    }

    @Test
    fun `unreferenced complete object without upload is rejected`() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val p = tempFile("user.tar", "data")
        val o = obj("s1_base", "user.tar", p.name to p)
        val dir = "/remote/objects/s1_base"
        store.mkdirsStrict(dir)
        store.files["$dir/${p.name}"] = p.readBytes()
        store.files["$dir/user.tar.md5"] = "${o.md5}\n".toByteArray()

        try {
            coordinator.commit(manifest("s1", o), emptyMap())
            fail("expected missing upload failure")
        } catch (e: SnapshotStoreException) {
            assertTrue(e.message.orEmpty().contains("Unreferenced remote object"))
        }

        assertNull(coordinator.readHead())
        assertTrue(store.files.containsKey("$dir/${p.name}"))
    }

    @Test
    fun `referenced object with wrong part size is rejected`() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val p = tempFile("user.tar", "data")
        val o = obj("s1_base", "user.tar", p.name to p)
        val upload = SnapshotCommitCoordinator.UploadObject(o, mapOf(p.name to p), "${o.md5}\n")
        coordinator.commit(manifest("s1", o), mapOf("s1_base" to upload))
        val dir = "/remote/objects/s1_base"
        store.files["$dir/${p.name}"] = "short".toByteArray()

        try {
            coordinator.commit(manifest("s2", o, parent = "s1"), emptyMap())
            fail("expected failure")
        } catch (_: SnapshotStoreException) {
        }
        assertEquals("s1", coordinator.readHead()?.snapshots?.get("user"))
    }

    @Test
    fun `referenced object with same-size corrupt bytes is rejected by remote md5 verification`() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val p = tempFile("user.tar", "good")
        val o = obj("s1_base", "user.tar", p.name to p)
        val upload = SnapshotCommitCoordinator.UploadObject(o, mapOf(p.name to p), "${o.md5}\n")
        coordinator.commit(manifest("s1", o), mapOf("s1_base" to upload))
        val dir = "/remote/objects/s1_base"
        store.files["$dir/${p.name}"] = "evil".toByteArray()
        coordinator.commit(manifest("s2", o, parent = "s1"), emptyMap())
        assertTrue(store.reads.none { "/objects/" in it })
        store.ops.clear()

        try {
            coordinator.verifyHistory()
            fail("expected remote content md5 failure")
        } catch (e: SnapshotStoreException) {
            assertTrue(e.message.orEmpty().contains("remote content md5 mismatch"))
        }

        assertEquals("s2", coordinator.readHead()?.snapshots?.get("user"))
        assertTrue(store.ops.none { it.startsWith("deleteDir:") || it.startsWith("write:/remote/snapshots/") || it.startsWith("replace:") })
    }

    @Test
    fun `referenced object with wrong md5 sidecar is rejected`() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val p = tempFile("user.tar", "data")
        val o = obj("s1_base", "user.tar", p.name to p)
        val upload = SnapshotCommitCoordinator.UploadObject(o, mapOf(p.name to p), "${o.md5}\n")
        coordinator.commit(manifest("s1", o), mapOf("s1_base" to upload))
        val dir = "/remote/objects/s1_base"
        store.files["$dir/user.tar.md5"] = "00000000000000000000000000000000\n".toByteArray()

        coordinator.commit(manifest("s2", o, parent = "s1"), emptyMap())
        assertTrue(store.reads.none { "/objects/" in it })
        try {
            coordinator.verifyRemoteChain("s2")
            fail("expected sidecar failure")
        } catch (_: SnapshotStoreException) {
        }
        assertEquals("s2", coordinator.readHead()?.snapshots?.get("user"))
    }

    @Test
    fun `referenced object with missing part is rejected`() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val p1 = tempFile("user.tar.part.aa", "one")
        val p2 = tempFile("user.tar.part.bb", "two")
        val o = obj("s1_base", "user.tar", p1.name to p1, p2.name to p2)
        val upload = SnapshotCommitCoordinator.UploadObject(o, mapOf(p1.name to p1, p2.name to p2), "${o.md5}\n")
        coordinator.commit(manifest("s1", o), mapOf("s1_base" to upload))
        val dir = "/remote/objects/s1_base"
        store.files.remove("$dir/${p2.name}")

        try {
            coordinator.commit(manifest("s2", o, parent = "s1"), emptyMap())
            fail("expected missing part failure")
        } catch (_: SnapshotStoreException) {
        }
        assertEquals("s1", coordinator.readHead()?.snapshots?.get("user"))
    }

    @Test
    fun `unsorted manifest entries are canonicalized before read-back comparison`() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val p = tempFile("user.tar", "data")
        val o = obj("s1_base", "user.tar", p.name to p)
        val m = manifest(
            id = "s1",
            base = o,
            entries = listOf(entry("pkg/b"), entry("pkg/a")),
        )

        coordinator.commit(m, mapOf("s1_base" to SnapshotCommitCoordinator.UploadObject(o, mapOf(p.name to p), "${o.md5}\n")))

        val remote = coordinator.readManifest("s1")
        assertNotNull(remote)
        assertEquals(listOf("pkg/a", "pkg/b"), remote!!.entries.map { it.path })
        assertEquals("s1", coordinator.readHead()?.snapshots?.get("user"))
    }

    @Test
    fun `reused base object is verified but not uploaded again`() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val p1 = tempFile("user.tar", "base")
        val o1 = obj("s1_base", "user.tar", p1.name to p1)
        coordinator.commit(manifest("s1", o1), mapOf("s1_base" to SnapshotCommitCoordinator.UploadObject(o1, mapOf(p1.name to p1), "${o1.md5}\n")))
        store.ops.clear()

        val p2 = tempFile("delta.tar", "delta")
        val o2 = obj("s2_delta", "delta.tar", p2.name to p2)
        val m2 = manifest("s2", o1, listOf(FileSnapshotChainUtil.DeltaStep(1, o2)), parent = "s1")
        coordinator.commit(
            m2,
            mapOf("s2_delta" to SnapshotCommitCoordinator.UploadObject(o2, mapOf(p2.name to p2), "${o2.md5}\n")),
        )

        assertTrue(store.ops.none { it.contains("upload:/remote/objects/s1_base/") })
        assertTrue(store.ops.any { it.contains("upload:/remote/objects/s2_delta/") })
        assertEquals("s2", coordinator.readHead()?.snapshots?.get("user"))
        coordinator.verifyChainObjects(m2)
    }

    @Test
    fun `duplicate snapshot id with different content is rejected without changing head`() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val p = tempFile("user.tar", "data")
        val o = obj("s1_base", "user.tar", p.name to p)
        val m = manifest("s1", o)
        val upload = SnapshotCommitCoordinator.UploadObject(o, mapOf(p.name to p), "${o.md5}\n")
        coordinator.commit(m, mapOf("s1_base" to upload))

        try {
            coordinator.commit(m.copy(createdAt = m.createdAt + 1), mapOf("s1_base" to upload))
            fail("expected failure")
        } catch (_: SnapshotStoreException) {
        }
        assertEquals("s1", coordinator.readHead()?.snapshots?.get("user"))
    }

    @Test
    fun `gc deletes only unreferenced objects and aborts on corrupt manifest`() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val p1 = tempFile("base1.tar", "base1")
        val o1 = obj("s1_base", "base1.tar", p1.name to p1)
        coordinator.commit(manifest("s1", o1), mapOf("s1_base" to SnapshotCommitCoordinator.UploadObject(o1, mapOf(p1.name to p1), "${o1.md5}\n")))
        val p2 = tempFile("base2.tar", "base2")
        val o2 = obj("s2_base", "base2.tar", p2.name to p2)
        coordinator.commit(
            manifest("s2", o2, parent = "s1"),
            mapOf("s2_base" to SnapshotCommitCoordinator.UploadObject(o2, mapOf(p2.name to p2), "${o2.md5}\n")),
        )
        store.mkdirsStrict("/remote/objects/orphan")
        store.files["/remote/objects/orphan/junk"] = byteArrayOf(1)

        val gc = SnapshotGarbageCollector(store, "/remote")
        val first = gc.collect()
        assertEquals(listOf("orphan"), first.deletedObjectIds)
        assertTrue(first.keptObjectIds.containsAll(listOf("s1_base", "s2_base")))

        // 删除历史 s1 清单后，s1_base 不再被引用，可被 GC 清理。
        store.files.remove("/remote/snapshots/s1.json")
        val second = gc.collect()
        assertEquals(listOf("s1_base"), second.deletedObjectIds)
        assertTrue(second.keptObjectIds.contains("s2_base"))

        // 损坏清单必须中止 GC，不能猜测性删除对象。
        store.files["/remote/snapshots/s2.json"] = "not-json".toByteArray()
        store.mkdirsStrict("/remote/objects/orphan2")
        try {
            gc.collect()
            fail("expected failure")
        } catch (_: SnapshotStoreException) {
        }
        assertTrue(store.dirs.contains("/remote/objects/orphan2"))
    }

    @Test
    fun `legacy gc aborts with zero deletions when head or snapshots are missing`() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val p1 = tempFile("base1.tar", "base1")
        val o1 = obj("s1_base", "base1.tar", p1.name to p1)
        coordinator.commit(manifest("s1", o1), mapOf("s1_base" to SnapshotCommitCoordinator.UploadObject(o1, mapOf(p1.name to p1), "${o1.md5}\n")))
        val gc = SnapshotGarbageCollector(store, "/remote")

        // 1. Missing head -> zero deletion
        val savedHead = store.files.remove(coordinator.headPath())!!
        store.ops.clear()
        try {
            gc.collect()
            fail("expected missing head failure")
        } catch (_: SnapshotStoreException) {
        }
        assertTrue(store.ops.none { it.startsWith("delete") })
        assertTrue(store.dirs.contains("/remote/objects/s1_base"))

        // 2. Missing snapshots dir -> zero deletion
        store.files[coordinator.headPath()] = savedHead
        store.files.keys.removeIf { it.startsWith("/remote/snapshots/") }
        store.dirs.remove("/remote/snapshots")
        store.ops.clear()
        try {
            gc.collect()
            fail("expected missing snapshots dir failure")
        } catch (_: SnapshotStoreException) {
        }
        assertTrue(store.ops.none { it.startsWith("delete") })
        assertTrue(store.dirs.contains("/remote/objects/s1_base"))
    }

    @Test
    fun `verifyRemoteChain validates objects from every manifest in the chain`() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val p1 = tempFile("base.tar", "base")
        val o1 = obj("s1_base", "base.tar", p1.name to p1)
        val p2 = tempFile("delta.tar", "delta")
        val o2 = obj("s2_delta", "delta.tar", p2.name to p2)
        coordinator.commit(manifest("s1", o1), mapOf("s1_base" to SnapshotCommitCoordinator.UploadObject(o1, mapOf(p1.name to p1), "${o1.md5}\n")))
        coordinator.commit(
            manifest("s2", o1, listOf(FileSnapshotChainUtil.DeltaStep(1, o2)), parent = "s1"),
            mapOf("s2_delta" to SnapshotCommitCoordinator.UploadObject(o2, mapOf(p2.name to p2), "${o2.md5}\n")),
        )
        store.files["/remote/objects/s1_base/${p1.name}"] = "evil".toByteArray()

        try {
            coordinator.verifyRemoteChain("s2")
            fail("expected base object verification failure")
        } catch (e: SnapshotStoreException) {
            assertTrue(e.message.orEmpty().contains("s1_base"))
        }
    }

    @Test
    fun `daily checks read only one cumulative manifest but deep audit reads each object once`() {
        val store = FakeStore()
        val co = SnapshotCommitCoordinator(store, "/remote")
        val part = tempFile("user.tar", "content")
        val obj = obj("old", part.name, part.name to part)
        val base = manifest("s1", obj)
        co.commit(base, mapOf("old" to SnapshotCommitCoordinator.UploadObject(obj, mapOf(part.name to part), obj.md5)))
        val step = FileSnapshotChainUtil.DeltaStep(1)
        val second = manifest("s2", obj, listOf(step), "s1").copy(ancestorIds = listOf("s1"))
        co.commit(second, emptyMap(), previous = base)
        store.reads.clear()
        val old = requireNotNull(co.readManifest("s2"))
        val third = manifest("s3", obj, listOf(step, step.copy(sequence = 2)), "s2")
            .copy(ancestorIds = listOf("s1", "s2"))
        co.commit(third, emptyMap(), previous = old)
        co.verifyBackupMetadata(third)
        assertEquals(listOf(co.manifestPath("s2")), store.reads.filter { "/snapshots/" in it })
        assertTrue(store.reads.none { "/objects/" in it })
        assertEquals(part.length(), co.verifyHistory())
        assertEquals(1, store.reads.count { it.endsWith("/user.tar") })
        store.files.remove(co.manifestPath("s1"))
        assertTrue(runCatching { co.verifyBackupMetadata(third) }.isFailure)
        assertTrue(runCatching { co.verifyHistory() }.isFailure)
    }

    @Test
    fun `periodic audit walks packages and stops on cancellation missing directory and corrupt bytes`() {
        val store = FakeStore()
        assertTrue(runCatching { SnapshotCommitCoordinator.verifyAllPackages(store, "/remote") }.isFailure)
        val root = FileSnapshotChainUtil.packagesRoot("/remote", "org.demo", 10)
        val co = SnapshotCommitCoordinator(store, root)
        val file = tempFile("user.tar", "abcd")
        val obj = obj("obj", file.name, file.name to file)
        co.commit(manifest("m", obj), mapOf("obj" to SnapshotCommitCoordinator.UploadObject(obj, mapOf(file.name to file), obj.md5)))
        assertEquals(4L, SnapshotCommitCoordinator.verifyAllPackages(store, "/remote"))
        val stopped = runCatching { SnapshotCommitCoordinator.verifyAllPackages(store, "/remote") {
            throw java.util.concurrent.CancellationException()
        } }
        assertTrue(stopped.exceptionOrNull() is java.util.concurrent.CancellationException)
        store.files["$root/objects/obj/user.tar"] = "evil".toByteArray()
        co.verifyBackupMetadata(requireNotNull(co.readManifest("m")))
        assertTrue(runCatching { SnapshotCommitCoordinator.verifyAllPackages(store, "/remote") }.isFailure)
    }

    @Test
    fun `readChain follows parents and detects cycles`() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val p = tempFile("base.tar", "data")
        val o1 = obj("s1_base", "base.tar", p.name to p)
        val o2 = obj("s2_base", "base.tar", p.name to p)
        // 两个不同 id 的对象，避免链内重复引用校验失败。
        val m1 = manifest("s1", o1)
        coordinator.commit(m1, mapOf("s1_base" to SnapshotCommitCoordinator.UploadObject(o1, mapOf(p.name to p), "${o1.md5}\n")))
        val m2 = manifest("s2", o2, parent = "s1")
        coordinator.commit(m2, mapOf("s2_base" to SnapshotCommitCoordinator.UploadObject(o2, mapOf(p.name to p), "${o2.md5}\n")))

        assertEquals(listOf("s1", "s2"), coordinator.readChain("s2").map { it.snapshotId })

        // 制造循环引用，必须报错而不是死循环。
        val cyclic = FileSnapshotChainUtil.serializeManifest(m1.copy(parentSnapshotId = "s2"))
        store.files["/remote/snapshots/s1.json"] = cyclic.toByteArray()
        try {
            coordinator.readChain("s2")
            fail("expected cycle failure")
        } catch (_: SnapshotStoreException) {
        }
    }

    @Test
    fun `v1 commit is idempotent when retrying after manifest written or head already published`() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val p = tempFile("base.tar", "data")
        val o1 = obj("s1_base", "base.tar", p.name to p)
        val m1 = manifest("s1", o1)
        val upload = SnapshotCommitCoordinator.UploadObject(o1, mapOf(p.name to p), "${o1.md5}\n")

        // First commit fails at head publication after object & manifest are already written.
        store.failOn = { it == "replace:/remote/.incremental-head.json" }
        try {
            coordinator.commit(m1, mapOf("s1_base" to upload))
            fail("expected head publish failure")
        } catch (_: Exception) {
        }
        assertTrue(store.existsStrict("/remote/snapshots/s1.json"))
        assertNull(coordinator.readHead())

        // Retry with same manifest succeeds idempotently.
        store.failOn = null
        val head1 = coordinator.commit(m1, mapOf("s1_base" to upload))
        assertEquals("s1", head1.snapshots["user"])

        // Retrying again after head is already published is also idempotent.
        val head2 = coordinator.commit(m1, mapOf("s1_base" to upload))
        assertEquals(head1, head2)
    }

    @Test
    fun `v1 commit rejects existing manifest with different content`() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val p = tempFile("base.tar", "data")
        val o1 = obj("s1_base", "base.tar", p.name to p)
        val m1 = manifest("s1", o1)
        val m1Different = m1.copy(createdAt = m1.createdAt + 1)
        val upload = SnapshotCommitCoordinator.UploadObject(o1, mapOf(p.name to p), "${o1.md5}\n")

        coordinator.commit(m1, mapOf("s1_base" to upload))
        try {
            coordinator.commit(m1Different, mapOf("s1_base" to upload))
            fail("expected different manifest content failure")
        } catch (e: SnapshotStoreException) {
            assertTrue(e.message!!.contains("different content"))
        }
    }

    @Test
    fun `commit does not hold global SNAPSHOT_STORE_LOCK or other package lock during upload`() {
        val store = object : FakeStore() {
            var otherLockAcquiredDuringUpload = false
            override fun uploadNewFileStrict(localFile: File, remoteDir: String, onUploading: (Long, Long) -> Unit) {
                val t = Thread {
                    synchronized(SnapshotCommitCoordinator.SNAPSHOT_STORE_LOCK) {
                        synchronized(SnapshotCommitCoordinator.lockFor("/other-pkg")) {
                            otherLockAcquiredDuringUpload = true
                        }
                    }
                }
                t.start()
                t.join(2000)
                super.uploadNewFileStrict(localFile, remoteDir, onUploading)
            }
        }
        val coordinator = SnapshotCommitCoordinator(store, "/pkg-a")
        val p = tempFile("base.tar", "payload")
        val o1 = obj("s1_base", "base.tar", p.name to p)
        val upload = SnapshotCommitCoordinator.UploadObject(o1, mapOf(p.name to p), "${o1.md5}\n", preverifiedMd5 = true)
        coordinator.commit(manifest("s1", o1), mapOf("s1_base" to upload))
        assertTrue("Other package lock must not be blocked during upload", store.otherLockAcquiredDuringUpload)
    }

    @Test
    fun `uploadObject skips redundant full-file MD5 read when preverifiedMd5 is true`() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val p = tempFile("base.tar", "payload")
        val fakeMd5 = "0123456789abcdef0123456789abcdef"
        val o1 = FileSnapshotChainUtil.SnapshotObject(
            objectId = "s1_base",
            archiveName = "base.tar",
            md5 = fakeMd5,
            totalSize = p.length(),
            parts = listOf(FileSnapshotChainUtil.ObjectPart(p.name, p.length())),
        )
        // With preverifiedMd5 = true, uploadObject trusts the preverified MD5 and still validates size & sidecar.
        val upload = SnapshotCommitCoordinator.UploadObject(o1, mapOf(p.name to p), "$fakeMd5\n", preverifiedMd5 = true)
        coordinator.uploadObject(o1, upload) {}
        assertTrue(store.existsStrict("/remote/objects/s1_base/${p.name}"))
    }

    @Test
    fun `uploadObjectWithResume enforces local MD5 when resuming existing remote dir even if preverifiedMd5 is true`() {
        val store = FakeStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote")
        val p1 = tempFile("user.tar.part.aa", "good-1")
        val p2 = tempFile("user.tar.part.bb", "good-2")
        val o1 = obj("s1_base", "user.tar", p1.name to p1, p2.name to p2)
        val dir = "/remote/objects/s1_base"
        store.mkdirsStrict(dir)
        store.files["$dir/${p1.name}"] = p1.readBytes()

        // Same-size tampering of p2
        p2.writeText("evil-2")
        val upload = SnapshotCommitCoordinator.UploadObject(
            `object` = o1,
            partFiles = mapOf(p1.name to p1, p2.name to p2),
            md5Text = "${o1.md5}\n",
            preverifiedMd5 = true,
        )
        val existing = store.listEntriesStrict(dir)!!
        store.ops.clear()
        try {
            coordinator.uploadObjectWithResume(
                obj = o1,
                upload = upload,
                existingEntries = existing,
                resumeGrant = SnapshotCommitCoordinator.ResumeGrant(objectId = o1.objectId, uploadedParts = setOf(p1.name)),
                onProgress = {},
            )
            fail("expected local MD5 mismatch failure on resume")
        } catch (e: SnapshotStoreException) {
            assertTrue(e.message.orEmpty().contains("md5 mismatch", ignoreCase = true))
        }
        assertFalse("$dir/${p2.name}" in store.files)
        assertTrue(store.ops.none { it.startsWith("upload:") || it.startsWith("write:") || it.startsWith("delete") })
    }
}
