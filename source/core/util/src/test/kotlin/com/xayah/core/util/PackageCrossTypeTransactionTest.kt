package com.xayah.core.util

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.ByteArrayInputStream
import java.io.File
import java.io.InputStream
import java.io.Writer
import java.security.MessageDigest

class PackageCrossTypeTransactionTest {
    @get:Rule
    val temp = TemporaryFolder()

    @Test
    fun trackerReportsCommittedUncommittedFailedAndSkippedExplicitly() {
        val tracker = PackageCrossTypeTracker("backup", "com.tencent.mm", 0)
        tracker.record("apk", TypeCommitState.COMMITTED)
        tracker.record("user", TypeCommitState.STAGED)
        tracker.record("user_de", TypeCommitState.SKIPPED)
        tracker.record("data", TypeCommitState.FAILED, "ENOSPC")
        tracker.record("obb", TypeCommitState.UNCOMMITTED)

        assertTrue(tracker.hasFailure)
        assertEquals("data", tracker.failedType)
        tracker.markStagedAsUncommitted()

        val summary = tracker.formatSummary()
        assertTrue(summary.contains("failed=[data]"))
        assertTrue(summary.contains("committed=[apk]"))
        assertTrue(summary.contains("uncommitted=[user, obb]"))
        assertTrue(summary.contains("skipped=[user_de]"))
        assertTrue(summary.contains("reason=ENOSPC"))
    }

    @Test
    fun trackerPromotesStagedToCommittedOnBatchSuccess() {
        val tracker = PackageCrossTypeTracker("backup", "com.example.app", 0)
        tracker.record("user", TypeCommitState.STAGED)
        tracker.record("data", TypeCommitState.STAGED)
        tracker.markStagedAsCommitted()

        assertFalse(tracker.hasFailure)
        assertEquals(listOf("user", "data"), tracker.typesIn(TypeCommitState.COMMITTED))
        assertTrue(tracker.typesIn(TypeCommitState.STAGED).isEmpty())
    }

    @Test
    fun deferredHeadPublishPreventsMixedGenerationAndCommitsAtomically() {
        val store = InMemoryRemoteStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote/snapshots/packages/com.example/0")

        val userUpload = createUpload("obj-user-1", "user.tar", "user-payload")
        val dataUpload = createUpload("obj-data-1", "data.tar", "data-payload")

        val userManifest = createManifest("snap-user-1", "user", userUpload.`object`)
        val dataManifest = createManifest("snap-data-1", "data", dataUpload.`object`)

        // Stage both DataTypes without publishing head
        coordinator.commit(
            manifest = userManifest,
            uploads = mapOf(userUpload.`object`.objectId to userUpload),
            expectedHeadId = null,
            publishHead = false,
        )
        // Remote head must still be null after staging user (no partial/mixed head)
        assertNull(coordinator.readHead())

        coordinator.commit(
            manifest = dataManifest,
            uploads = mapOf(dataUpload.`object`.objectId to dataUpload),
            expectedHeadId = null,
            publishHead = false,
        )
        assertNull(coordinator.readHead())

        // Atomically publish both in one batch head update
        val head = coordinator.publishBatchHead(
            expectedHead = null,
            updates = listOf(
                PendingHeadUpdate("user", "snap-user-1"),
                PendingHeadUpdate("data", "snap-data-1"),
            ),
        )
        assertEquals(mapOf("user" to "snap-user-1", "data" to "snap-data-1"), head.snapshots)
        assertEquals(head, coordinator.readHead())
    }

    @Test(expected = SnapshotStoreException::class)
    fun publishBatchHeadRejectsConcurrentHeadChange() {
        val store = InMemoryRemoteStore()
        val coordinator = SnapshotCommitCoordinator(store, "/remote/snapshots/packages/com.example/0")

        val userUpload = createUpload("obj-user-1", "user.tar", "user-payload")
        val userManifest = createManifest("snap-user-1", "user", userUpload.`object`)
        coordinator.commit(
            manifest = userManifest,
            uploads = mapOf(userUpload.`object`.objectId to userUpload),
            expectedHeadId = null,
            publishHead = true,
        )

        // Attempt batch publish with stale expectedHead = null
        coordinator.publishBatchHead(
            expectedHead = null,
            updates = listOf(PendingHeadUpdate("data", "snap-data-1")),
        )
    }

    private fun createUpload(objectId: String, archiveName: String, content: String): SnapshotCommitCoordinator.UploadObject {
        val dir = temp.newFolder(objectId)
        val file = File(dir, archiveName).apply { writeText(content) }
        val bytes = content.toByteArray()
        val md5 = MessageDigest.getInstance("MD5").digest(bytes).joinToString("") { "%02x".format(it) }
        val obj = FileSnapshotChainUtil.SnapshotObject(
            objectId = objectId,
            archiveName = archiveName,
            totalSize = bytes.size.toLong(),
            md5 = md5,
            parts = listOf(FileSnapshotChainUtil.ObjectPart(archiveName, bytes.size.toLong())),
        )
        return SnapshotCommitCoordinator.UploadObject(obj, mapOf(archiveName to file), "$md5  $archiveName\n")
    }

    private fun createManifest(
        snapshotId: String,
        dataType: String,
        obj: FileSnapshotChainUtil.SnapshotObject,
    ): FileSnapshotChainUtil.SnapshotManifest {
        return FileSnapshotChainUtil.SnapshotManifest(
            schemaVersion = FileSnapshotChainUtil.SCHEMA_VERSION,
            snapshotId = snapshotId,
            parentSnapshotId = null,
            ancestorIds = emptyList(),
            dataType = dataType,
            archivePrefix = "com.example",
            compressionType = "TAR",
            exclusionList = emptyList(),
            createdAt = 1_700_000_000_000L,
            base = obj,
            deltaSteps = emptyList(),
            entries = listOf(
                FileSnapshotChainUtil.SnapshotEntry(
                    path = "file.txt",
                    type = FileSnapshotChainUtil.EntryType.FILE,
                    size = 4,
                    mtime = 1_700_000_000L,
                    mode = 0b110_100_100,
                    uid = 1000,
                    gid = 1000,
                    contentSha256 = "0".repeat(64),
                ),
            ),
        )
    }

    private class InMemoryRemoteStore : SnapshotRemoteStore {
        private val files = LinkedHashMap<String, ByteArray>()
        private val dirs = LinkedHashSet<String>()

        private fun norm(path: String) = path.trimEnd('/')

        override fun existsStrict(path: String): Boolean {
            val n = norm(path)
            return n in files || n in dirs
        }

        override fun listEntriesStrict(dir: String): List<SnapshotRemoteStore.RemoteEntry>? {
            val n = norm(dir)
            if (n !in dirs && files.keys.none { it.startsWith("$n/") }) return null
            val prefix = "$n/"
            val children = LinkedHashMap<String, SnapshotRemoteStore.RemoteEntry>()
            for ((k, v) in files) {
                if (!k.startsWith(prefix)) continue
                val rest = k.removePrefix(prefix)
                val slash = rest.indexOf('/')
                if (slash < 0) {
                    children[rest] = SnapshotRemoteStore.RemoteEntry(rest, v.size.toLong(), false)
                } else {
                    val sub = rest.substring(0, slash)
                    children.putIfAbsent(sub, SnapshotRemoteStore.RemoteEntry(sub, 0L, true))
                }
            }
            return children.values.toList()
        }

        override fun readTextStrict(path: String): String? = files[norm(path)]?.toString(Charsets.UTF_8)

        override fun openInputStreamStrict(path: String): InputStream? = files[norm(path)]?.let { ByteArrayInputStream(it) }

        override fun mkdirsStrict(dir: String) {
            dirs.add(norm(dir))
        }

        override fun writeNewTextStrict(path: String, text: String) {
            val n = norm(path)
            if (n in files) throw SnapshotStoreException("Already exists: $n")
            files[n] = text.toByteArray(Charsets.UTF_8)
        }

        override fun writeNewTextStreamStrict(path: String, write: (Writer) -> Unit) {
            val sw = java.io.StringWriter()
            write(sw)
            writeNewTextStrict(path, sw.toString())
        }

        override fun replaceTextStrict(path: String, text: String) {
            files[norm(path)] = text.toByteArray(Charsets.UTF_8)
        }

        override fun uploadNewFileStrict(localFile: File, remoteDir: String, onUploading: (Long, Long) -> Unit) {
            val n = "${norm(remoteDir)}/${localFile.name}"
            if (n in files) throw SnapshotStoreException("Already exists: $n")
            val bytes = localFile.readBytes()
            files[n] = bytes
            onUploading(bytes.size.toLong(), bytes.size.toLong())
        }

        override fun deleteFileStrict(path: String) {
            files.remove(norm(path))
        }

        override fun deleteDirRecursivelyStrict(dir: String) {
            val n = norm(dir)
            dirs.remove(n)
            files.keys.removeAll { it == n || it.startsWith("$n/") }
        }
    }
}
