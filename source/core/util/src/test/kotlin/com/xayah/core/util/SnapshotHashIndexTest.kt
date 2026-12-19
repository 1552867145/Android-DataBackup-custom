package com.xayah.core.util

import com.xayah.core.util.FileSnapshotChainUtil as Chain
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.ByteArrayOutputStream

class SnapshotHashIndexTest {
    private val file = Chain.SnapshotEntry("folder/文\n字", Chain.EntryType.FILE, 10, 20,
        contentSha256 = "a".repeat(64), dev = 3, inode = 4, mtimeNanos = 7)
    private fun index(entry: Chain.SnapshotEntry) = ByteArrayOutputStream().apply {
        SnapshotHashIndex.write(this, listOf(entry))
    }.toByteArray()

    @Test fun reuseRequiresMatchingFileIdentityAndTimes() {
        val cache = SnapshotHashIndex.read(index(file).inputStream())
        assertEquals(file.contentSha256, cache.lookup(file.path, 10, 20, 3, 4, 7))
        assertEquals(file.contentSha256, cache.lookup("renamed", 10, 20, 3, 4, 7))
        assertNull(cache.lookup("added", 10, 20, 3, 15, 7))
        assertNull(cache.lookup(file.path, 11, 20, 3, 4, 7))
        assertNull(cache.lookup(file.path, 10, 21, 3, 4, 7))
        assertNull(cache.lookup(file.path, 10, 20, 5, 4, 7))
        assertNull(cache.lookup(file.path, 10, 20, 3, 5, 7))
        assertNull(cache.lookup(file.path, 10, 20, 3, 4, 9))
        assertNull(SnapshotHashIndex.EMPTY.lookup(file.path, 10, 20, 3, 4, 7))
    }

    @Test fun ambiguousHardLinksDoNotSupplyRenameHashes() {
        val content = ByteArrayOutputStream().apply {
            SnapshotHashIndex.write(this, listOf(file, file.copy(path = "alias")))
        }
        val index = SnapshotHashIndex.read(content.toByteArray().inputStream())
        assertNull(index.lookup("renamed", 10, 20, 3, 4, 7))
        assertEquals(file.contentSha256, index.lookup("alias", 10, 20, 3, 4, 7))
    }

    @Test fun invalidAndIncompleteIndexesCannotPass() {
        val bytes = index(file)
        assertTrue(runCatching { SnapshotHashIndex.read(bytes.copyOf(bytes.size - 1).inputStream()) }.isFailure)
        for (bad in listOf(file.copy(contentSha256 = "bad"), file.copy(type = Chain.EntryType.DIR),
            file.copy(inode = -1), file.copy(dev = -1))) {
            assertNull(SnapshotHashIndex.read(index(bad).inputStream()).lookup(file.path, 10, 20, 3, 4, 7))
        }
    }
}
