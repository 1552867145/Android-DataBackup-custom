package com.xayah.core.util

import com.xayah.core.util.FileSnapshotChainUtil as Chain
import java.io.ByteArrayOutputStream
import org.junit.Assert.*
import org.junit.Test

/** Exercise the final lookup, including rename fallback, after a retry invalidates an identity. */
class SnapshotForcedHashTest {
    private fun file(path: String, dev: Long = 3, inode: Long = 4) = Chain.SnapshotEntry(
        path, Chain.EntryType.FILE, size = 6, mtime = 100, contentSha256 = "a".repeat(64),
        dev = dev, inode = inode, mtimeNanos = 5,
    )
    private fun index(previous: List<Chain.SnapshotEntry>, forced: Set<String>): SnapshotHashIndex {
        val encoded = ByteArrayOutputStream().also {
            SnapshotHashIndex.write(it, SnapshotHashIndex.reusableEntries(previous, forced))
        }.toByteArray()
        return SnapshotHashIndex.read(encoded.inputStream())
    }

    @Test fun changedHardLinkCannotRegainOldHashThroughEitherAliasOrRename() {
        val first = file("db/main.db")
        val alias = first.copy(path = "aliases/main.db")
        val otherDevice = first.copy(path = "other-device/main.db", dev = 7)
        val otherInode = first.copy(path = "unrelated/52G", inode = 80)
        val cache = index(listOf(first, alias, otherDevice, otherInode), setOf(first.path))
        for (path in listOf(first.path, alias.path, "renamed/main.db")) {
            assertNull("Forced identity was reused for $path", cache.lookup(path, 6, 100, 3, 4, 5))
        }
        assertEquals(otherDevice.contentSha256, cache.lookup(otherDevice.path, 6, 100, 7, 4, 5))
        assertEquals(otherInode.contentSha256, cache.lookup(otherInode.path, 6, 100, 3, 80, 5))
    }

    @Test fun forcingBothPathsOfARenameLeavesUnrelatedIdentityReusable() {
        val old = file("old-name")
        val unrelated = file("keep", inode = 81)
        val cache = index(listOf(old, unrelated), setOf("old-name", "new-name"))
        assertNull(cache.lookup("new-name", 6, 100, old.dev, old.inode, 5))
        assertEquals(unrelated.contentSha256, cache.lookup("keep", 6, 100, unrelated.dev, unrelated.inode, 5))
    }

    @Test fun missingIdentityAndDeletedPathsDoNotInvalidateUnrelatedHashes() {
        val unknown = file("missing-identity", dev = -1, inode = -1)
        val valid = file("unchanged")
        val cache = index(listOf(unknown, valid), setOf("missing-identity", "already-deleted"))
        assertNull(cache.lookup(unknown.path, 6, 100, -1, -1, 5))
        assertEquals(valid.contentSha256, cache.lookup("renamed-unchanged", 6, 100, 3, 4, 5))
    }
}
