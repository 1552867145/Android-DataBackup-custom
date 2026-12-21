package com.xayah.core.util

import com.xayah.core.util.FileSnapshotChainUtil.EntryType
import com.xayah.core.util.FileSnapshotChainUtil.ObjectPart
import com.xayah.core.util.FileSnapshotChainUtil.SnapshotEntry
import com.xayah.core.util.FileSnapshotChainUtil.SnapshotManifest
import com.xayah.core.util.FileSnapshotChainUtil.SnapshotObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream

class ManifestCompressionTest {
    private fun sampleManifest(entryCount: Int = 500): SnapshotManifest {
        val entries = (0 until entryCount).map { i ->
            SnapshotEntry(
                path = "img_$i.jpg",
                type = EntryType.FILE,
                size = 4096L + i,
                mtime = 1_700_000_000L + i,
                mode = 0b110100100,
                uid = 10123,
                gid = 10123,
                symlinkTarget = null,
                contentSha256 = i.toString(16).padStart(64, 'a'),
                dev = 25L,
                inode = 100_000L + i,
                mtimeNanos = 123_456L,
            )
        }
        return SnapshotManifest(
            snapshotId = "snap-zstd-1",
            dataType = "user",
            createdAt = 1_700_000_123L,
            parentSnapshotId = null,
            archivePrefix = "user",
            compressionType = "ZSTD",
            base = SnapshotObject(
                objectId = "obj-base-1",
                archiveName = "user.tar.zst",
                md5 = "0".repeat(32),
                totalSize = 1024L,
                parts = listOf(ObjectPart("user.tar.zst", 1024L)),
            ),
            entries = entries,
        )
    }

    @Test
    fun `compresses manifest with zstd magic and round-trips losslessly`() {
        val manifest = sampleManifest(500)
        val plainJson = FileSnapshotChainUtil.serializeManifest(manifest)
        val plainBytes = plainJson.toByteArray(Charsets.UTF_8)

        val compressedOut = ByteArrayOutputStream()
        ManifestCompression.writeCompressedUtf8(compressedOut) { writer ->
            FileSnapshotChainUtil.writeManifest(manifest, writer)
        }
        val compressedBytes = compressedOut.toByteArray()

        assertTrue("Expected zstd magic header", ManifestCompression.isZstdMagic(compressedBytes))
        assertTrue(
            "Expected significant compression (${compressedBytes.size} vs ${plainBytes.size})",
            compressedBytes.size < plainBytes.size / 4,
        )

        val parsed = ManifestCompression.openDecodedReader(ByteArrayInputStream(compressedBytes))
            .buffered()
            .use(FileSnapshotChainUtil::readManifest)
        assertEquals(manifest.copy(entries = manifest.entries.sortedBy { it.path }), parsed)
    }

    @Test
    fun `reads legacy uncompressed JSON manifest transparently`() {
        val manifest = sampleManifest(20)
        val plainBytes = FileSnapshotChainUtil.serializeManifest(manifest).toByteArray(Charsets.UTF_8)

        assertFalse(ManifestCompression.isZstdMagic(plainBytes))

        val parsed = ManifestCompression.openDecodedReader(ByteArrayInputStream(plainBytes))
            .buffered()
            .use(FileSnapshotChainUtil::readManifest)
        assertEquals(manifest.copy(entries = manifest.entries.sortedBy { it.path }), parsed)
    }

    @Test
    fun `handles tiny or empty inputs safely`() {
        val empty = ByteArray(0)
        assertFalse(ManifestCompression.isZstdMagic(empty))
        assertEquals("", ManifestCompression.openDecodedReader(ByteArrayInputStream(empty)).readText())

        val tiny = "{}".toByteArray(Charsets.UTF_8)
        assertFalse(ManifestCompression.isZstdMagic(tiny))
        assertEquals("{}", ManifestCompression.openDecodedReader(ByteArrayInputStream(tiny)).readText())
    }

    @Test
    fun `consumer proguard rules preserve zstd-jni classes and JNI fields`() {
        val rulesFile = java.io.File("consumer-rules.pro")
        assertTrue("Expected consumer-rules.pro in core:util module", rulesFile.isFile)
        val content = rulesFile.readText()
        assertTrue(
            "Expected -keep rule for com.github.luben.zstd.** to prevent R8 stripping JNI-accessed fields (srcPos/dstPos)",
            content.contains("-keep class com.github.luben.zstd.** { *; }"),
        )
    }
}
