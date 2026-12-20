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
import java.io.File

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
    fun `matches exact path, renamed unique inode, and rejects mismatched or ambiguous hard-link`() {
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
            chunkRecords = 100,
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
        assertTrue(dir.listFiles().orEmpty().isEmpty())
    }

    @Test
    fun `merges multiple sorted runs and resolves lookups across sparse blocks`() {
        val dir = tempFolder.newFolder("cache-multirun")
        val count = 1_500
        val entries = (0 until count).map { i ->
            val hex = i.toString(16).padStart(64, '0')
            fileEntry(
                path = "data/dir_${i % 17}/file_$i.bin",
                size = 1000L + i,
                mtime = 1_700_000_000L + i,
                dev = 7L,
                inode = 10_000L + i,
                nanos = (i % 1000).toLong(),
                hash = hex,
            )
        }
        val payload = encodeEntries(entries)
        var lastProgress = -1L

        val lookup = DiskSnapshotHashLookup.readInternal(
            directory = dir,
            input = ByteArrayInputStream(payload),
            progress = { lastProgress = it },
            chunkRecords = 200, // Forces 8 sorted runs + k-way merge
        )

        lookup.use {
            assertEquals(count.toLong(), lastProgress)
            for (i in 0 until count) {
                val expectedHash = i.toString(16).padStart(64, '0')
                assertEquals(
                    expectedHash,
                    it.lookup("data/dir_${i % 17}/file_$i.bin", 1000L + i, 1_700_000_000L + i, 7L, 10_000L + i, (i % 1000).toLong()),
                )
            }
            // Spot-check renamed inode lookups
            assertEquals(
                42.toString(16).padStart(64, '0'),
                it.lookup("data/moved/file_42_new.bin", 1042L, 1_700_000_042L, 7L, 10_042L, 42L),
            )
            assertNull(it.lookup("data/missing.bin", 1L, 1L, 7L, 999_999L, 0L))
        }
        assertTrue(dir.listFiles().orEmpty().isEmpty())
    }

    @Test
    fun `scales beyond legacy 50k cap without degrading`() {
        val dir = tempFolder.newFolder("cache-scale")
        val count = 60_000
        val out = ByteArrayOutputStream(count * 96)
        val entries = (0 until count).map { i ->
            fileEntry(
                path = "w/f_$i",
                size = i.toLong(),
                mtime = 1_700_000_000L,
                dev = 3L,
                inode = i.toLong() + 1L,
                nanos = 0L,
                hash = i.toString(16).padStart(64, '0'),
            )
        }
        SnapshotHashIndex.write(out, entries)

        val lookup = DiskSnapshotHashLookup.readInternal(
            directory = dir,
            input = ByteArrayInputStream(out.toByteArray()),
            progress = {},
            chunkRecords = 15_000,
        )

        lookup.use {
            for (i in listOf(0, 1, 255, 256, 257, 29_999, 50_000, 59_999)) {
                val expected = i.toString(16).padStart(64, '0')
                assertEquals(expected, it.lookup("w/f_$i", i.toLong(), 1_700_000_000L, 3L, i.toLong() + 1L, 0L))
            }
        }
        assertTrue(dir.listFiles().orEmpty().isEmpty())
    }

    @Test
    fun `degrades to empty lookup when stream is corrupted and cleans up temp dir`() {
        val dir = tempFolder.newFolder("cache-corrupt")
        val corrupted = byteArrayOf(0x00, 0x05, 'a'.code.toByte()) // truncated DataInputStream

        val lookup = DiskSnapshotHashLookup.readInternal(
            directory = dir,
            input = ByteArrayInputStream(corrupted),
            progress = {},
            chunkRecords = 100,
        )

        lookup.use {
            assertNull(it.lookup("files/a.txt", 10, 100, 1, 11, 5))
        }
        assertTrue(dir.listFiles().orEmpty().isEmpty())
    }

    @Test
    fun `cleanAbandoned removes both directory and legacy file indexes`() {
        val dir = tempFolder.newFolder("cache-clean")
        val abandonedDir = File(dir, "databackup-scan-index-old").apply {
            mkdirs()
            File(this, "records.dat").writeText("old")
        }
        val abandonedDb = File(dir, "databackup-scan-index-legacy.db").apply { writeText("db") }
        val unrelated = File(dir, "keep-me.txt").apply { writeText("ok") }

        DiskSnapshotHashLookup.cleanAbandoned(dir)

        assertTrue(!abandonedDir.exists())
        assertTrue(!abandonedDb.exists())
        assertTrue(unrelated.exists())
    }
}
