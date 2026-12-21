package com.xayah.core.service.util

import com.xayah.core.util.SplitUtil
import com.xayah.core.util.command.SELinux
import com.xayah.core.util.model.ShellResult
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Test
import java.io.File
import java.io.FileNotFoundException
import java.io.IOException
import java.nio.file.Files
import java.nio.file.attribute.PosixFilePermission

class PackageSnapshotPackingTest {
    private fun runSh(command: String): Int {
        val proc = ProcessBuilder("/bin/sh", "-c", command)
            .redirectErrorStream(true)
            .start()
        proc.inputStream.readBytes()
        return proc.waitFor()
    }

    private fun runBashPipefail(command: String): ShellResult {
        val proc = ProcessBuilder("/bin/bash", "-o", "pipefail", "-c", command)
            .redirectErrorStream(true)
            .start()
        val lines = proc.inputStream.bufferedReader().use { it.readLines() }
        val code = proc.waitFor()
        return ShellResult(code = code, input = listOf(command), out = lines)
    }

    private fun currentUidGid(): Pair<Int, Int> {
        val res = runBashPipefail("printf '%s:%s' \"\$(id -u)\" \"\$(id -g)\"")
        assertEquals(0, res.code)
        val (u, g) = res.outString.trim().split(":")
        return u.toInt() to g.toInt()
    }

    private fun realAdoptFiles(): suspend (File, List<String>) -> ShellResult {
        val (uid, gid) = currentUidGid()
        return { dir, paths ->
            val cmd = SELinux.buildAdoptAppPrivateFilesCommand(
                referenceDir = dir.absolutePath,
                filePaths = paths,
                uid = uid,
                gid = gid,
            )
            runBashPipefail(cmd)
        }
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
        val parts = SplitUtil.listParts(archive.path)
        assertEquals(true, parts.size >= 3)
        assertFalse(tarStatus.exists())
        assertFalse(compStatus.exists())
    }

    @Test
    fun `finalizePackedParts recovers permission-restricted single split part before rename and read`() = runBlocking {
        val dir = Files.createTempDirectory("pack-eacces-single").toFile().apply { deleteOnExit() }
        val src = File(dir, "src").apply { mkdirs() }
        File(src, "chat.db").writeText("wechat-payload")
        val list = File(dir, "paths").apply {
            writeBytes("chat.db\u0000".toByteArray(Charsets.UTF_8))
        }
        val archive = File(dir, "user.tar.zst")
        val tarStatus = File(dir, "tar.exit")
        val compStatus = File(dir, "comp.exit")

        val cmd = PackageSnapshotPacking.buildStreamingSplitPackCommand(
            source = src.path,
            listPath = list.path,
            archivePath = archive.path,
            compressor = "cat",
            splitThreshold = 1024L * 1024L,
            tarStatusPath = tarStatus.path,
            compStatusPath = compStatus.path,
        )
        assertEquals(0, runSh(cmd))
        val rawPart = File(SplitUtil.listParts(archive.path).single())
        // Simulate real-device KernelSU root-owned 0600 part unreadable by app UID:
        // parent dir is writable (so rename succeeds), but opening the file raises EACCES.
        assertEquals(0, runBashPipefail("chmod 000 -- '${rawPart.absolutePath}'").code)
        try {
            rawPart.inputStream().use { it.readBytes() }
            fail("Expected EACCES (FileNotFoundException) on permission-restricted part")
        } catch (_: FileNotFoundException) {
            // Reproduced pre-fix failure mode
        }

        val partPaths = PackageSnapshotPacking.finalizePackedParts(
            directory = dir,
            archive = archive,
            splitThreshold = 1024L * 1024L,
            description = "unit-single",
            objectId = "obj-1",
            source = src.path,
            adoptFiles = realAdoptFiles(),
        )
        assertEquals(listOf(archive.path), partPaths)
        assertFalse("Original .part.aaa must be renamed to archive", rawPart.exists())
        assertTrue(archive.isFile)
        assertEquals(
            setOf(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE),
            Files.getPosixFilePermissions(archive.toPath()),
        )
        val bytes = archive.inputStream().use { it.readBytes() }
        assertTrue(bytes.isNotEmpty())
        val plan = SplitUtil.validateStreamingArchivePlan(archive, partPaths, 1024L * 1024L)
        assertEquals(bytes.size.toLong(), plan.totalSize)
    }

    @Test
    fun `finalizePackedParts recovers permission-restricted multi-part split files`() = runBlocking {
        val dir = Files.createTempDirectory("pack-eacces-multi").toFile().apply { deleteOnExit() }
        val src = File(dir, "src").apply { mkdirs() }
        File(src, "big.bin").writeBytes(ByteArray(12 * 1024) { (it % 251).toByte() })
        val list = File(dir, "paths").apply {
            writeBytes("big.bin\u0000".toByteArray(Charsets.UTF_8))
        }
        val archive = File(dir, "user.tar.zst")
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
        assertEquals(0, runSh(cmd))
        val rawParts = SplitUtil.listParts(archive.path)
        assertTrue("Expected >= 3 split parts", rawParts.size >= 3)
        rawParts.forEach { p ->
            assertEquals(0, runBashPipefail("chmod 000 -- '$p'").code)
            try {
                File(p).inputStream().use { it.readBytes() }
                fail("Expected EACCES on permission-restricted part $p")
            } catch (_: FileNotFoundException) {
                // Reproduced pre-fix failure mode
            }
        }

        val partPaths = PackageSnapshotPacking.finalizePackedParts(
            directory = dir,
            archive = archive,
            splitThreshold = 4096L,
            description = "unit-multi",
            objectId = "obj-2",
            source = src.path,
            adoptFiles = realAdoptFiles(),
        )
        assertEquals(rawParts, partPaths)
        assertFalse("Multi-part must not create monolithic archive", archive.exists())
        val expectedMode = setOf(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE)
        var totalBytes = 0L
        partPaths.forEach { p ->
            val file = File(p)
            assertEquals(expectedMode, Files.getPosixFilePermissions(file.toPath()))
            totalBytes += file.inputStream().use { it.readBytes().size }
        }
        val plan = SplitUtil.validateStreamingArchivePlan(archive, partPaths, 4096L)
        assertEquals(totalBytes, plan.totalSize)
        assertEquals(rawParts.size, plan.parts.size)
    }

    @Test
    fun `finalizePackedParts recovers permission-restricted unsplit archive when threshold is disabled`() = runBlocking {
        val dir = Files.createTempDirectory("pack-eacces-unsplit").toFile().apply { deleteOnExit() }
        val src = File(dir, "src").apply { mkdirs() }
        File(src, "note.txt").writeText("unsplit-payload")
        val list = File(dir, "paths").apply {
            writeBytes("note.txt\u0000".toByteArray(Charsets.UTF_8))
        }
        val archive = File(dir, "user.tar.zst")
        val tarStatus = File(dir, "tar.exit")
        val compStatus = File(dir, "comp.exit")

        val cmd = PackageSnapshotPacking.buildStreamingSplitPackCommand(
            source = src.path,
            listPath = list.path,
            archivePath = archive.path,
            compressor = "cat",
            splitThreshold = 0L,
            tarStatusPath = tarStatus.path,
            compStatusPath = compStatus.path,
        )
        assertEquals(0, runSh(cmd))
        assertEquals(0, runBashPipefail("chmod 000 -- '${archive.absolutePath}'").code)

        val partPaths = PackageSnapshotPacking.finalizePackedParts(
            directory = dir,
            archive = archive,
            splitThreshold = 0L,
            description = "unit-unsplit",
            objectId = "obj-3",
            source = src.path,
            adoptFiles = realAdoptFiles(),
        )
        assertEquals(listOf(archive.path), partPaths)
        assertEquals(
            setOf(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE),
            Files.getPosixFilePermissions(archive.toPath()),
        )
        assertTrue(archive.inputStream().use { it.readBytes().isNotEmpty() })
    }

    @Test
    fun `finalizePackedParts throws IOException if permission convergence fails or no parts exist`() = runBlocking {
        val dir = Files.createTempDirectory("pack-eacces-fail").toFile().apply { deleteOnExit() }
        val archive = File(dir, "user.tar.zst")

        try {
            PackageSnapshotPacking.finalizePackedParts(
                directory = dir,
                archive = archive,
                splitThreshold = 4096L,
                description = "unit-empty",
                objectId = "obj-4",
                source = dir.path,
                adoptFiles = { _, _ -> ShellResult(0, emptyList(), emptyList()) },
            )
            fail("Expected IOException when no split parts exist")
        } catch (e: IOException) {
            assertTrue(e.message.orEmpty().contains("no archive parts"))
        }

        val part = File(dir, "user.tar.zst.part.aaa").apply { writeText("data") }
        try {
            PackageSnapshotPacking.finalizePackedParts(
                directory = dir,
                archive = archive,
                splitThreshold = 4096L,
                description = "unit-adopt-fail",
                objectId = "obj-5",
                source = dir.path,
                adoptFiles = { _, _ -> ShellResult(1, emptyList(), listOf("chown: Operation not permitted")) },
            )
            fail("Expected IOException when adoptFiles fails")
        } catch (e: IOException) {
            assertTrue(e.message.orEmpty().contains("permission convergence failed"))
            assertTrue(e.message.orEmpty().contains("Operation not permitted"))
        }
        assertTrue("Part must not be renamed when adoption fails", part.exists())
        assertFalse(archive.exists())
    }
}
