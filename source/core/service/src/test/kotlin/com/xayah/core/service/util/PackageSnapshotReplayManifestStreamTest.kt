package com.xayah.core.service.util

import com.xayah.core.util.FileSnapshotChainUtil as Chain
import com.xayah.core.util.PackageLogicalSnapshot as Logical
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Test
import java.io.StringWriter

class PackageSnapshotReplayManifestStreamTest {
    private val shaA = "a".repeat(64)
    private val shaB = "b".repeat(64)
    private val md5 = "0".repeat(32)

    @Test
    fun writeInstallManifestStreamsV1WithAndWithoutExclusions() {
        val entries = listOf(
            Chain.SnapshotEntry(path = "files", type = Chain.EntryType.DIR, mode = 0x1c0, mtime = 100L),
            Chain.SnapshotEntry(path = "files/keep.db", type = Chain.EntryType.FILE, size = 12L, mode = 0x180, mtime = 101L, contentSha256 = shaA),
            Chain.SnapshotEntry(path = "files/skip.tmp", type = Chain.EntryType.FILE, size = 4L, mode = 0x180, mtime = 102L, contentSha256 = shaB),
        )
        val obj = Chain.SnapshotObject(
            objectId = "obj-1",
            archiveName = "obj-1.tar.zst",
            md5 = md5,
            totalSize = 16L,
            parts = listOf(Chain.ObjectPart(name = "obj-1.tar.zst", size = 16L)),
        )
        val manifest = Chain.SnapshotManifest(
            snapshotId = "snap-1",
            dataType = "user",
            createdAt = 1000L,
            archivePrefix = "com.example.app",
            compressionType = "ZSTD",
            exclusionList = emptyList(),
            base = obj,
            entries = entries,
        )

        val fullOut = StringWriter()
        PackageSnapshotReplay.writeInstallManifest(
            logical = null,
            latest = manifest,
            writer = fullOut,
            hasExclusions = false,
        )
        assertEquals(Chain.serializeManifest(manifest), fullOut.toString())

        val filteredOut = StringWriter()
        PackageSnapshotReplay.writeInstallManifest(
            logical = null,
            latest = manifest,
            writer = filteredOut,
            hasExclusions = true,
            include = { it != "files/skip.tmp" },
        )
        val parsed = Chain.parseManifest(filteredOut.toString())
        assertNotNull(parsed)
        assertEquals(listOf("files", "files/keep.db"), parsed!!.entries.map { it.path })
    }

    @Test
    fun writeInstallManifestStreamsV2WithAndWithoutExclusions() {
        val obj1 = Chain.SnapshotObject(
            objectId = "obj-1",
            archiveName = "obj-1.tar.zst",
            md5 = md5,
            totalSize = 12L,
            parts = listOf(Chain.ObjectPart(name = "obj-1.tar.zst", size = 12L)),
        )
        val obj2 = Chain.SnapshotObject(
            objectId = "obj-2",
            archiveName = "obj-2.tar.zst",
            md5 = md5,
            totalSize = 4L,
            parts = listOf(Chain.ObjectPart(name = "obj-2.tar.zst", size = 4L)),
        )
        val cat1 = Logical.CatalogRef("obj-1", "members/obj-1-$shaA.json", 50L, shaA)
        val cat2 = Logical.CatalogRef("obj-2", "members/obj-2-$shaB.json", 50L, shaB)
        val manifest = Logical.Manifest(
            snapshotId = "snap-2",
            representationId = "rep-2",
            dataType = "user",
            createdAt = 2000L,
            archivePrefix = "com.example.app",
            compressionType = "ZSTD",
            exclusionList = emptyList(),
            entries = listOf(
                Chain.SnapshotEntry(path = "files", type = Chain.EntryType.DIR, mode = 0x1c0, mtime = 100L),
                Chain.SnapshotEntry(path = "files/keep.db", type = Chain.EntryType.FILE, size = 12L, mode = 0x180, mtime = 101L, contentSha256 = shaA),
                Chain.SnapshotEntry(path = "files/skip.tmp", type = Chain.EntryType.FILE, size = 4L, mode = 0x180, mtime = 102L, contentSha256 = shaB),
            ),
            objects = listOf(obj1, obj2),
            catalogs = listOf(cat1, cat2),
            sources = listOf(
                Logical.FileSource("files/keep.db", "obj-1", 0),
                Logical.FileSource("files/skip.tmp", "obj-2", 0),
            ),
        )

        val fullOut = StringWriter()
        PackageSnapshotReplay.writeInstallManifest(
            logical = manifest,
            latest = null,
            writer = fullOut,
            hasExclusions = false,
        )
        assertEquals(Logical.serializeManifest(manifest), fullOut.toString())

        val filteredOut = StringWriter()
        PackageSnapshotReplay.writeInstallManifest(
            logical = manifest,
            latest = null,
            writer = filteredOut,
            hasExclusions = true,
            include = { it != "files/skip.tmp" },
        )
        val parsed = Logical.parseManifest(filteredOut.toString())
        assertNotNull(parsed)
        assertEquals(listOf("files", "files/keep.db"), parsed!!.entries.map { it.path })
        assertEquals(listOf("obj-1"), parsed.objects.map { it.objectId })
        assertEquals(listOf("obj-1"), parsed.catalogs.map { it.objectId })
    }
}
