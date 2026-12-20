package com.xayah.core.util

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File
import java.security.MessageDigest

class SplitUtilTest {
    @get:Rule
    val folder = TemporaryFolder()

    private val archive = "user_0.tar.zst"

    private fun md5(bytes: ByteArray): String =
        MessageDigest.getInstance("MD5").digest(bytes).joinToString("") { "%02x".format(it) }

    private fun writeArchive(bytes: ByteArray): File =
        File(folder.root, archive).apply { writeBytes(bytes) }

    private fun writePart(name: String, bytes: ByteArray): String =
        File(folder.root, name).apply { writeBytes(bytes) }.path

    private inline fun expectIllegal(block: () -> Unit) {
        try {
            block()
            fail("Expected IllegalArgumentException")
        } catch (_: IllegalArgumentException) {
        }
    }

    @Test
    fun `isPartOf only matches exact three lowercase suffix`() {
        assertTrue(SplitUtil.isPartOf("$archive.part.aaa", archive))
        assertTrue(SplitUtil.isPartOf("$archive.part.zzz", archive))
        listOf(
            archive,
            "$archive.md5",
            "$archive.part",
            "$archive.part.aa",
            "$archive.part.aaaa",
            "$archive.part.AAA",
            "$archive.part.aAa",
            "$archive.part.aa1",
            "$archive.part.aaa.md5",
            "$archive.part.aaa.extra",
            "other.tar.zst.part.aaa",
        ).forEach { assertFalse(it, SplitUtil.isPartOf(it, archive)) }
    }

    @Test
    fun `listParts returns strict volumes in byte order`() {
        val dir = folder.newFolder()
        listOf("aaa", "aab", "aac", "aaz", "aba").reversed().forEach {
            File(dir, "$archive.part.$it").writeText(it)
        }
        File(dir, archive).writeText("archive")
        File(dir, "$archive.md5").writeText("md5")
        File(dir, "$archive.part.AAA").writeText("upper")
        File(dir, "$archive.part.aaaa").writeText("long")
        File(dir, "other.tar.zst.part.aaa").writeText("other")

        val parts = SplitUtil.listParts(File(dir, archive).path)

        assertEquals(
            listOf("aaa", "aab", "aac", "aaz", "aba").map { File(dir, "$archive.part.$it").path },
            parts,
        )
    }

    @Test
    fun `listParts tolerates a missing directory`() {
        assertEquals(emptyList<String>(), SplitUtil.listParts(File(folder.root, "nope").path + File.separator + archive))
    }

    @Test
    fun `totalBytes sums volume sizes`() {
        val dir = folder.newFolder()
        File(dir, "$archive.part.aaa").writeBytes(ByteArray(3))
        File(dir, "$archive.part.aab").writeBytes(ByteArray(2))

        val parts = SplitUtil.listParts(File(dir, archive).path)

        assertEquals(5L, SplitUtil.totalBytes(parts))
    }

    @Test
    fun `shouldSplit only when threshold is enabled and archive is strictly larger`() {
        assertFalse(SplitUtil.shouldSplit(100, 0))
        assertFalse(SplitUtil.shouldSplit(100, -1))
        assertFalse(SplitUtil.shouldSplit(100, 100))
        assertTrue(SplitUtil.shouldSplit(101, 100))
    }

    @Test
    fun `validateArchivePlan accepts unsplit archive and exact sidecar`() {
        val bytes = "0123456789".toByteArray()
        val file = writeArchive(bytes)
        val hash = md5(bytes)

        val plan = SplitUtil.validateArchivePlan(file, listOf(file.path), thresholdBytes = 10)

        assertEquals(listOf(file.name), plan.partFiles.map { it.name })
        assertEquals(10L, plan.totalSize)
        assertEquals(hash, plan.md5)
        assertEquals("$hash  $archive", plan.sidecarText)
        assertEquals(listOf(FileSnapshotChainUtil.ObjectPart(archive, 10L)), plan.parts)
    }

    @Test
    fun `validateArchivePlan accepts ordered split archive with matching md5`() {
        val bytes = "0123456789".toByteArray()
        val file = writeArchive(bytes)
        val parts = listOf(
            writePart("$archive.part.aaa", bytes.copyOfRange(0, 6)),
            writePart("$archive.part.aab", bytes.copyOfRange(6, 10)),
        )

        val plan = SplitUtil.validateArchivePlan(file, parts, thresholdBytes = 5)

        assertEquals(parts.map { File(it).name }, plan.parts.map { it.name })
        assertEquals(listOf(6L, 4L), plan.parts.map { it.size })
        assertEquals(10L, plan.totalSize)
        assertEquals(md5(bytes), plan.md5)
        assertEquals("${md5(bytes)}  $archive", plan.sidecarText)
    }

    @Test
    fun `validateArchivePlan rejects missing empty and size mismatched parts`() {
        val bytes = "abcdefghij".toByteArray()
        val file = writeArchive(bytes)
        val a = writePart("$archive.part.aaa", bytes.copyOfRange(0, 5))
        val b = writePart("$archive.part.aab", bytes.copyOfRange(5, 10))

        expectIllegal { SplitUtil.validateArchivePlan(file, listOf(a), 5) }
        val empty = writePart("$archive.part.aaa", ByteArray(0))
        expectIllegal { SplitUtil.validateArchivePlan(file, listOf(empty, b), 5) }
        val shortPart = writePart("$archive.part.aab", bytes.copyOfRange(5, 9))
        expectIllegal { SplitUtil.validateArchivePlan(file, listOf(a, shortPart), 5) }
    }

    @Test
    fun `validateArchivePlan rejects duplicates wrong order illegal names and bad md5`() {
        val bytes = "abcdefghij".toByteArray()
        val file = writeArchive(bytes)
        val a = writePart("$archive.part.aaa", bytes.copyOfRange(0, 5))
        val b = writePart("$archive.part.aab", bytes.copyOfRange(5, 10))
        val upper = writePart("$archive.part.AAA", bytes.copyOfRange(0, 5))
        val extraSuffix = writePart("$archive.part.aaa.tmp", bytes.copyOfRange(0, 5))
        val corrupted = writePart("$archive.part.aaa", "xxxxx".toByteArray())

        expectIllegal { SplitUtil.validateArchivePlan(file, listOf(a, a, b), 5) }
        expectIllegal { SplitUtil.validateArchivePlan(file, listOf(b, a), 5) }
        expectIllegal { SplitUtil.validateArchivePlan(file, listOf(upper, b), 5) }
        expectIllegal { SplitUtil.validateArchivePlan(file, listOf(extraSuffix, b), 5) }
        expectIllegal { SplitUtil.validateArchivePlan(file, listOf(corrupted, b), 5) }
    }

    @Test
    fun `validateArchivePlan rejects split plan for archive under threshold`() {
        val bytes = "abcdefghij".toByteArray()
        val file = writeArchive(bytes)
        val a = writePart("$archive.part.aaa", bytes.copyOfRange(0, 5))
        val b = writePart("$archive.part.aab", bytes.copyOfRange(5, 10))

        expectIllegal { SplitUtil.validateArchivePlan(file, listOf(a, b), thresholdBytes = 10) }
        expectIllegal { SplitUtil.validateArchivePlan(file, listOf(a), thresholdBytes = 10) }
    }

    @Test
    fun `validateStreamingArchivePlan accepts split parts without monolithic archive file`() {
        val bytes = "abcdefghij".toByteArray()
        val archiveFile = File(folder.root, archive)
        // Monolithic archive file does NOT exist on disk
        val a = writePart("$archive.part.aaa", bytes.copyOfRange(0, 5))
        val b = writePart("$archive.part.aab", bytes.copyOfRange(5, 10))

        val plan = SplitUtil.validateStreamingArchivePlan(archiveFile, listOf(a, b), thresholdBytes = 5)
        assertEquals(10L, plan.totalSize)
        assertEquals(2, plan.parts.size)
        assertEquals(md5(bytes), plan.md5)
        assertEquals("${md5(bytes)}  $archive", plan.sidecarText)
    }
}