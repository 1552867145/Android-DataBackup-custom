package com.xayah.core.rootservice.impl

import com.xayah.core.util.FileSnapshotChainUtil.EntryType
import com.xayah.core.util.FileSnapshotChainUtil.SnapshotEntry
import com.xayah.core.util.SnapshotHashIndex
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream

class DiskSnapshotHashLookupTest {
    @get:Rule
    val tempFolder = TemporaryFolder()

    private fun encodeEntries(entries: List<SnapshotEntry>): ByteArray {
        val out = ByteArrayOutputStream()
        SnapshotHashIndex.write(out, entries)
        return out.toByteArray()
    }

    private fun fileEntry(
        path: String,
        size: Long = 128L,
        mtime: Long = 1_700_000_000L,
        dev: Long = 10L,
        inode: Long = 100L,
        nanos: Long = 42L,
        hash: String = "a".repeat(64),
    ) = SnapshotEntry(
        path = path,
        type = EntryType.FILE,
        size = size,
        mtime = mtime,
        mode = 0b110100100,
        uid = 1000,
        gid = 1000,
        symlinkTarget = null,
        contentSha256 = hash,
        dev = dev,
        inode = inode,
        mtimeNanos = nanos,
    )

    @Test
    fun `falls back to bounded in-memory lookup when SQLite open throws SecurityException`() {
        val dir = tempFolder.newFolder("cache")
        val hashA = "1".repeat(64)
        val hashB = "2".repeat(64)
        val hashHard = "3".repeat(64)
        val payload = encodeEntries(
            listOf(
                fileEntry("files/a.txt", size = 10, mtime = 100, dev = 1, inode = 11, nanos = 5, hash = hashA),
                fileEntry("files/b.txt", size = 20, mtime = 200, dev = 1, inode = 12, nanos = 6, hash = hashB),
                fileEntry("files/hard1.txt", size = 30, mtime = 300, dev = 1, inode = 99, nanos = 7, hash = hashHard),
                fileEntry("files/hard2.txt", size = 30, mtime = 300, dev = 1, inode = 99, nanos = 7, hash = hashHard),
            )
        )
        var lastProgress = -1L

        val lookup = DiskSnapshotHashLookup.readInternal(
            directory = dir,
            input = ByteArrayInputStream(payload),
            progress = { lastProgress = it },
            maxInMemoryRecords = 100,
            openDatabase = {
                throw SecurityException(
                    "Unable to find app for caller android.app.IApplicationThread\$Stub\$Proxy when getting content provider settings"
                )
            },
        )

        lookup.use {
            assertEquals(4L, lastProgress)
            // Exact path match
            assertEquals(hashA, it.lookup("files/a.txt", 10, 100, 1, 11, 5))
            // Renamed file with unique (dev, inode) identity
            assertEquals(hashB, it.lookup("files/b-renamed.txt", 20, 200, 1, 12, 6))
            // Mismatched size or mtime does not reuse
            assertNull(it.lookup("files/a.txt", 11, 100, 1, 11, 5))
            assertNull(it.lookup("files/a.txt", 10, 101, 1, 11, 5))
            // Hard-link path matches directly, but renamed/unknown path for ambiguous hard-link inode returns null
            assertEquals(hashHard, it.lookup("files/hard1.txt", 30, 300, 1, 99, 7))
            assertNull(it.lookup("files/hard3.txt", 30, 300, 1, 99, 7))
        }
        // Temp SQLite file was cleaned up on open failure
        assertTrue(dir.listFiles().orEmpty().isEmpty())
    }

    @Test
    fun `degrades to empty lookup when fallback exceeds in-memory record cap`() {
        val dir = tempFolder.newFolder("cache-cap")
        val hashA = "a".repeat(64)
        val payload = encodeEntries(
            listOf(
                fileEntry("files/1.txt", inode = 1, hash = hashA),
                fileEntry("files/2.txt", inode = 2, hash = hashA),
                fileEntry("files/3.txt", inode = 3, hash = hashA),
            )
        )
        var lastProgress = -1L

        val lookup = DiskSnapshotHashLookup.readInternal(
            directory = dir,
            input = ByteArrayInputStream(payload),
            progress = { lastProgress = it },
            maxInMemoryRecords = 2,
            openDatabase = { throw SecurityException("AMS settings provider unavailable in RootService") },
        )

        lookup.use {
            assertEquals(3L, lastProgress)
            assertNull(it.lookup("files/1.txt", 128L, 1_700_000_000L, 10L, 1L, 42L))
            assertNull(it.lookup("files/2.txt", 128L, 1_700_000_000L, 10L, 2L, 42L))
        }
    }

    @Test
    fun `degrades to empty lookup when fallback stream is corrupted`() {
        val dir = tempFolder.newFolder("cache-corrupt")
        val corrupted = byteArrayOf(0x00, 0x05, 'a'.code.toByte()) // truncated DataInputStream

        val lookup = DiskSnapshotHashLookup.readInternal(
            directory = dir,
            input = ByteArrayInputStream(corrupted),
            progress = {},
            maxInMemoryRecords = 100,
            openDatabase = { throw SecurityException("AMS settings provider unavailable in RootService") },
        )

        lookup.use {
            assertNull(it.lookup("files/a.txt", 10, 100, 1, 11, 5))
        }
    }
}
