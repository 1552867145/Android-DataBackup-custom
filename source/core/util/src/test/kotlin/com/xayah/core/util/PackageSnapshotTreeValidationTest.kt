package com.xayah.core.util

import com.xayah.core.util.FileSnapshotChainUtil as Chain
import org.junit.Assert.*
import org.junit.Test

class PackageSnapshotTreeValidationTest {
    private fun file(path: String) = Chain.SnapshotEntry(path, Chain.EntryType.FILE, 7, -1234, 420,
        contentSha256 = "a".repeat(64))
    private fun dir(path: String) = Chain.SnapshotEntry(path, Chain.EntryType.DIR, mtime = -1234, mode = 448)
    private fun link(path: String, target: String?) = Chain.SnapshotEntry(path, Chain.EntryType.SYMLINK,
        mtime = -1234, mode = 511, symlinkTarget = target)
    private fun failure(entries: List<Chain.SnapshotEntry>): String {
        val result = runCatching { PackageSnapshotTreeValidation.validate(entries) }
        assertTrue("expected invalid tree", result.exceptionOrNull() is IllegalArgumentException)
        return result.exceptionOrNull()!!.message.orEmpty()
    }

    @Test fun absoluteAndPosixLiteralTargetsArePreserved() {
        val entries = listOf(dir("d"), file("d/f"), link("outside", "/data/app/com.tencent.mm/lib"),
            link("dangling", "/no/such/target"), link("d/relative", "../outside"),
            link("literal-backslash", "folder\\name"), link("literal-colon", "C:filename"))
        PackageSnapshotTreeValidation.validate(entries)
        assertEquals("/data/app/com.tencent.mm/lib", entries.single { it.path == "outside" }.symlinkTarget)
    }

    @Test fun everySymlinkDescendantIsRejectedEvenWhenIntermediateDirectoryIsPresent() {
        val entries = listOf(link("jump", "/outside"), dir("jump/dir"), file("jump/dir/file"))
        val error = failure(entries.reversed())
        assertTrue(error, "below a symlink" in error)
        assertTrue(error, "ancestor=jump" in error)
        assertTrue(error, "target=/outside" in error)
        // Segment boundaries matter: a different directory whose name shares a prefix is safe.
        PackageSnapshotTreeValidation.validate(listOf(link("jump", "/outside"), dir("jump-safe"), file("jump-safe/f")))
    }

    @Test fun relativeEscapeAndMissingTargetsStillFailWithPathAndActualValue() {
        for (target in listOf<String?>("../escape", null, "", "bad\u0000target")) {
            val error = failure(listOf(link("jump", target)))
            assertTrue(error, "path=jump" in error)
            assertTrue(error, "target=$target" in error)
        }
        val error = failure(listOf(dir("d"), link("d/jump", "../../escape")))
        assertTrue(error, "actualDepth=-1" in error)
    }

    @Test fun negativeTimestampsAreRetainedAndMillisecondOverflowIsRejected() {
        for (mtime in listOf(-1L, -123456789L, PackageSnapshotTreeValidation.MIN_MTIME_SECONDS,
            PackageSnapshotTreeValidation.MAX_MTIME_SECONDS)) {
            val entry = file("f").copy(mtime = mtime)
            PackageSnapshotTreeValidation.validate(listOf(entry))
            assertEquals(mtime, entry.mtime)
            assertEquals(mtime * 1000L, Math.multiplyExact(mtime, 1000L))
        }
        for (mtime in listOf(Long.MIN_VALUE, Long.MAX_VALUE,
            PackageSnapshotTreeValidation.MIN_MTIME_SECONDS - 1L, PackageSnapshotTreeValidation.MAX_MTIME_SECONDS + 1L)) {
            val error = failure(listOf(file("f").copy(mtime = mtime)))
            assertTrue(error, "mtime seconds" in error)
            assertTrue(error, "path=f" in error)
            assertTrue(error, "actual=$mtime" in error)
        }
    }

    @Test fun invalidMetadataAlwaysNamesTheFieldPathAndActualValue() {
        val invalid = listOf(file("f").copy(mode = 4096) to "mode",
            file("f").copy(size = -1) to "size", file("f").copy(contentSha256 = null) to "SHA256",
            file("f").copy(mtimeNanos = 1000000000) to "mtime nanoseconds",
            file("f").copy(dev = -2) to "device", file("f").copy(inode = -2) to "inode")
        for ((entry, field) in invalid) {
            val error = failure(listOf(entry))
            assertTrue(error, field in error)
            assertTrue(error, "path=f" in error)
            assertTrue(error, "actual=" in error)
        }
        assertTrue(failure(listOf(file("f"), file("f"))).contains("Duplicate snapshot entry: path=f"))
    }

    @Test fun unorderedLegacyTreesKeepParentAndSegmentChecksWithoutAFileMap() {
        val entries = listOf(file("a/file"), file("a-sibling"), dir("a"), dir("a/deep"), file("a/deep/file"))
        val originalOrder = entries.map { it.path }
        PackageSnapshotTreeValidation.validate(entries)
        assertEquals(originalOrder, entries.map { it.path })
        PackageSnapshotTreeValidation.validate(listOf(file("missing/file")))
        assertTrue(failure(listOf(file("a"), file("a/file"))).contains("ancestor=a actualType=FILE"))
        assertTrue(failure(listOf(file("a/file"), dir("a"), file("a/file"))).contains("Duplicate snapshot entry"))
    }

    @Test fun punctuationPrefixSiblingsNeverHideAnExistingDirectoryAncestor() {
        val variants = listOf(
            listOf(dir("a"), file("a/LOG"), file("a/LOG.old")),
            listOf(dir("a"), file("a/LOG"), dir("a/LOG.old"), file("a/LOG.old/file")),
            listOf(dir("a"), file("a/x"), file("a/x-1"), file("a/x.1"), file("a/x0")),
            listOf(dir("a"), dir("a/deep"), file("a/deep/LOG"), file("a/deep/LOG.old")),
            listOf(dir("a"), link("a/LOG", "/outside"), file("a/LOG.old")),
            listOf(link("a", "/outside"), dir("a.old"), file("a.old/file"), file("a-safe")),
        )
        for (entries in variants) {
            PackageSnapshotTreeValidation.validate(entries)
            PackageSnapshotTreeValidation.validate(entries.reversed())
        }
    }

    @Test fun legacyImplicitDirectoriesPreserveEntriesAndRejectEveryExplicitNonDirectoryAncestor() {
        for (entries in listOf(listOf(file("missing/deep/file")),
            listOf(dir("a"), file("a/missing/file")),
            listOf(file("a/LOG"), file("a/LOG.old")))) {
            val before = entries.toList()
            PackageSnapshotTreeValidation.validate(entries)
            assertEquals(before, entries)
        }
        for (entries in listOf(listOf(file("a"), file("a/missing/file")),
            listOf(file("a"), file("a-safe"), file("a/file")),
            listOf(dir("a"), file("a/LOG"), file("a/LOG.old"), file("a/LOG/file")))) {
            val error = failure(entries)
            assertTrue(error, "below a file" in error)
            assertTrue(error, "actualType=FILE" in error)
        }
        for (entries in listOf(listOf(link("a", "/outside"), file("a/missing/file")),
            listOf(link("a", "/outside"), file("a-safe"), file("a/file")),
            listOf(dir("a"), link("a/LOG", "/outside"), file("a/LOG.old"), file("a/LOG/file")))) {
            assertTrue(failure(entries).contains("below a symlink"))
        }
    }

    @Test fun orderedLazyLargeTreeRequiresExactlyOneSequentialDecodePerEntry() {
        var decoded = 0
        val entries = object : AbstractList<Chain.SnapshotEntry>(), PathSortedSnapshotEntries {
            override val size = 100_001
            override fun get(index: Int): Chain.SnapshotEntry {
                decoded++
                if (index == 0) return dir("a")
                val suffix = if (index % 2 == 0) ".old" else ""
                return file("a/" + ((index - 1) / 2).toString().padStart(7, '0') + suffix)
            }
        }
        PackageSnapshotTreeValidation.validate(entries)
        assertEquals(entries.size, decoded)
    }
}
