package com.xayah.core.util

import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File
import java.io.RandomAccessFile
import java.nio.file.Files

class FileUtilTest {
    @get:Rule
    val tempFolder = TemporaryFolder()

    @Test
    fun calculateSize_sparseFile_countsActualAllocatedBlocksNotLogicalSize() {
        val dir = tempFolder.newFolder("sparse_dir")
        val sparse = File(dir, "sparse.img")
        // 64 MiB logical size, only write 4 KiB at the start
        RandomAccessFile(sparse, "rw").use { raf ->
            raf.setLength(64L * 1024L * 1024L)
            raf.write(ByteArray(4096) { 0x5A })
        }

        val size = FileUtil.calculateSize(sparse.absolutePath)
        assertTrue("Expected allocated bytes > 0, got $size", size > 0L)
        assertTrue("Expected actual disk usage << 64 MiB, got $size", size < 1024L * 1024L)

        val dirSize = FileUtil.calculateSize(dir.absolutePath)
        assertTrue("Expected dir size << 64 MiB, got $dirSize", dirSize < 1024L * 1024L)
    }

    @Test
    fun calculateSize_hardLinks_countedOnce() {
        val dir = tempFolder.newFolder("hardlink_dir")
        val original = File(dir, "orig.bin")
        original.writeBytes(ByteArray(128 * 1024) { 0x11 })
        val singleSize = FileUtil.calculateSize(original.absolutePath)
        assertTrue("Expected single file >= 128 KiB, got $singleSize", singleSize >= 128L * 1024L)

        val link = File(dir, "link.bin")
        Files.createLink(link.toPath(), original.toPath())

        val dirSize = FileUtil.calculateSize(dir.absolutePath)
        // Directory size should be ~singleSize + dir metadata (4 KiB), definitely < 2 * singleSize
        assertTrue(
            "Expected hard links not double-counted: dirSize=$dirSize, singleSize=$singleSize",
            dirSize < singleSize * 2L,
        )
    }

    @Test
    fun calculateSize_internalSymlink_notFollowedAndNoLoop() {
        val outside = tempFolder.newFolder("outside")
        val bigFile = File(outside, "big.bin")
        bigFile.writeBytes(ByteArray(256 * 1024) { 0x22 })

        val dir = tempFolder.newFolder("symlink_dir")
        Files.createSymbolicLink(File(dir, "link_outside").toPath(), outside.toPath())
        Files.createSymbolicLink(File(dir, "link_self").toPath(), dir.toPath())

        val dirSize = FileUtil.calculateSize(dir.absolutePath)
        assertTrue(
            "Expected internal symlinks not followed: dirSize=$dirSize",
            dirSize < 64L * 1024L,
        )
    }

    @Test
    fun calculateSize_rootSymlinkToDirectory_traversesTarget() {
        val target = tempFolder.newFolder("target_dir")
        File(target, "data.bin").writeBytes(ByteArray(64 * 1024) { 0x33 })
        val rootLink = File(tempFolder.root, "root_link")
        Files.createSymbolicLink(rootLink.toPath(), target.toPath())

        val targetSize = FileUtil.calculateSize(target.absolutePath)
        val linkSize = FileUtil.calculateSize(rootLink.absolutePath)
        assertEquals(targetSize, linkSize)
    }

    @Test
    fun calculateSize_nonExistentPath_returnsZero() {
        assertEquals(0L, FileUtil.calculateSize("/non/existent/path/for/databackup/test"))
    }
}
