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
}
