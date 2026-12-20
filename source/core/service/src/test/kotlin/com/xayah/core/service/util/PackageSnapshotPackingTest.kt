package com.xayah.core.service.util

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Test
import java.io.File
import java.nio.file.Files

class PackageSnapshotPackingTest {
    private fun runSh(command: String): Int {
        val proc = ProcessBuilder("/bin/sh", "-c", command)
            .redirectErrorStream(true)
            .start()
        proc.inputStream.readBytes()
        return proc.waitFor()
    }

    @Test
    fun `compressed pipeline propagates tar failure instead of returning compressor exit 0`() {
        val dir = Files.createTempDirectory("pack-pipefail-test").toFile().apply { deleteOnExit() }
        val src = File(dir, "src").apply { mkdirs() }
        val list = File(dir, "paths").apply {
            // Reference a missing file so tar exits non-zero while `cat` (acting as compressor) exits 0.
            writeBytes("missing-file\u0000".toByteArray(Charsets.UTF_8))
        }
        val archive = File(dir, "out.tar.zst")
        val status = File(dir, "tar.exit")

        val cmd = PackageSnapshotPacking.buildPackCommand(src.path, list.path, archive.path, "cat", status.path)
        val exitCode = runSh(cmd)
        assertNotEquals(0, exitCode)
        assertFalse(status.exists())
    }

    @Test
    fun `compressed pipeline succeeds when both tar and compressor succeed`() {
        val dir = Files.createTempDirectory("pack-pipefail-ok").toFile().apply { deleteOnExit() }
        val src = File(dir, "src").apply { mkdirs() }
        File(src, "hello.txt").writeText("hello")
        val list = File(dir, "paths").apply {
            writeBytes("hello.txt\u0000".toByteArray(Charsets.UTF_8))
        }
        val archive = File(dir, "out.tar.zst")
        val status = File(dir, "tar.exit")

        val cmd = PackageSnapshotPacking.buildPackCommand(src.path, list.path, archive.path, "cat", status.path)
        val exitCode = runSh(cmd)
        assertEquals(0, exitCode)
        assertFalse(status.exists())
    }

    @Test
    fun `streaming split pipeline writes parts directly without creating monolithic archive`() {
        val dir = Files.createTempDirectory("pack-stream-split").toFile().apply { deleteOnExit() }
        val src = File(dir, "src").apply { mkdirs() }
        File(src, "big.bin").writeBytes(ByteArray(12 * 1024) { (it % 251).toByte() })
        val list = File(dir, "paths").apply {
            writeBytes("big.bin\u0000".toByteArray(Charsets.UTF_8))
        }
        val archive = File(dir, "out.tar.zst")
        val tarStatus = File(dir, "tar.exit")
        val compStatus = File(dir, "comp.exit")

        val cmd = PackageSnapshotPacking.buildStreamingSplitPackCommand(
            source = src.path,
            listPath = list.path,
            archivePath = archive.path,
            compressor = "cat",
            splitThreshold = 4096L,
            tarStatusPath = tarStatus.path,
            compStatusPath = compStatus.path,
        )
        val exitCode = runSh(cmd)
        assertEquals(0, exitCode)
        assertFalse("Monolithic archive must not be created", archive.exists())
        val parts = com.xayah.core.util.SplitUtil.listParts(archive.path)
        assertEquals(true, parts.size >= 3)
        assertFalse(tarStatus.exists())
        assertFalse(compStatus.exists())
    }
}
