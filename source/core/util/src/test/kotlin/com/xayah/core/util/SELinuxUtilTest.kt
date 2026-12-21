package com.xayah.core.util

import com.xayah.core.util.command.SELinux
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Test
import java.io.File
import java.io.FileNotFoundException
import java.nio.file.Files
import java.nio.file.attribute.PosixFilePermission

class SELinuxUtilTest {
    private data class ExecResult(val code: Int, val output: String)

    private fun runSh(command: String, extraPathPrefix: String? = null): ExecResult {
        val pb = ProcessBuilder("/bin/bash", "-o", "pipefail", "-c", command)
            .redirectErrorStream(true)
        if (extraPathPrefix != null) {
            val env = pb.environment()
            env["PATH"] = "$extraPathPrefix:${env["PATH"] ?: "/usr/bin:/bin"}"
        }
        val proc = pb.start()
        val output = proc.inputStream.bufferedReader().use { it.readText() }
        return ExecResult(proc.waitFor(), output)
    }

    private fun currentUidGid(): Pair<Int, Int> {
        val res = runSh("printf '%s:%s' \"\$(id -u)\" \"\$(id -g)\"")
        assertEquals(0, res.code)
        val (u, g) = res.output.trim().split(":")
        return u.toInt() to g.toInt()
    }

    private fun chmod(file: File, mode: String) {
        val res = runSh("chmod $mode -- '${file.absolutePath.replace("'", "'\"'\"'")}'")
        assertEquals("chmod $mode failed: ${res.output}", 0, res.code)
    }

    private fun writeShim(binDir: File, name: String, body: String) {
        val script = File(binDir, name)
        script.writeText("#!/bin/sh\n$body\n")
        assertTrue(script.setExecutable(true))
    }

    @Test
    fun `adopt command recovers permission-restricted files to strict 0600 and makes them readable`() {
        val dir = Files.createTempDirectory("selinux-adopt-mode").toFile().apply { deleteOnExit() }
        val p1 = File(dir, "user.tar.zst.part.aaa").apply { writeText("alpha") }
        val p2 = File(dir, "user.tar.zst.part.aab").apply { writeText("beta") }
        chmod(p1, "000")
        chmod(p2, "644")

        try {
            p1.inputStream().use { it.readBytes() }
            fail("Expected FileNotFoundException (EACCES) for 000 file before adoption")
        } catch (_: FileNotFoundException) {
            // Expected on non-root Linux test runner
        }

        val (uid, gid) = currentUidGid()
        val cmd = SELinux.buildAdoptAppPrivateFilesCommand(
            referenceDir = dir.absolutePath,
            filePaths = listOf(p1.absolutePath, p2.absolutePath),
            uid = uid,
            gid = gid,
        )
        val res = runSh(cmd)
        assertEquals("adopt failed: ${res.output}", 0, res.code)

        val expectedPerms = setOf(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE)
        assertEquals(expectedPerms, Files.getPosixFilePermissions(p1.toPath()))
        assertEquals(expectedPerms, Files.getPosixFilePermissions(p2.toPath()))
        assertEquals("alpha", p1.readText())
        assertEquals("beta", p2.readText())
    }

    @Test
    fun `adopt command copies directory SELinux MCS context via chcon when present`() {
        val dir = Files.createTempDirectory("selinux-adopt-ctx").toFile().apply { deleteOnExit() }
        val bin = File(dir, "shims").apply { mkdirs() }
        val log = File(dir, "chcon.log")
        val part = File(dir, "user.tar.zst.part.aaa").apply { writeText("payload") }
        val expectedCtx = "u:object_r:app_data_file:s0:c214,c256"

        writeShim(bin, "ls", """printf '%s %s\n' '$expectedCtx' '${dir.absolutePath}'""")
        writeShim(bin, "chcon", """printf '%s\n' "$*" > '${log.absolutePath}'""")
        writeShim(bin, "getenforce", "echo Enforcing")

        val (uid, gid) = currentUidGid()
        val cmd = SELinux.buildAdoptAppPrivateFilesCommand(
            referenceDir = dir.absolutePath,
            filePaths = listOf(part.absolutePath),
            uid = uid,
            gid = gid,
        )
        val res = runSh(cmd, extraPathPrefix = bin.absolutePath)
        assertEquals("adopt failed: ${res.output}", 0, res.code)
        assertTrue("Expected chcon to be invoked", log.exists())
        val chconArgs = log.readText().trim()
        assertEquals("-h $expectedCtx -- ${part.absolutePath}", chconArgs)
    }

    @Test
    fun `adopt command falls back to stat percent-C when ls -Zd omits context`() {
        val dir = Files.createTempDirectory("selinux-adopt-stat-fallback").toFile().apply { deleteOnExit() }
        val bin = File(dir, "shims").apply { mkdirs() }
        val log = File(dir, "chcon.log")
        val part = File(dir, "user.tar.zst").apply { writeText("payload") }
        val expectedCtx = "u:object_r:app_data_file:s0:c99,c100"

        writeShim(bin, "ls", """printf '? %s\n' '${dir.absolutePath}'""")
        writeShim(bin, "stat", """printf '%s\n' '$expectedCtx'""")
        writeShim(bin, "chcon", """printf '%s\n' "$*" > '${log.absolutePath}'""")
        writeShim(bin, "getenforce", "echo Enforcing")

        val (uid, gid) = currentUidGid()
        val cmd = SELinux.buildAdoptAppPrivateFilesCommand(
            referenceDir = dir.absolutePath,
            filePaths = listOf(part.absolutePath),
            uid = uid,
            gid = gid,
        )
        val res = runSh(cmd, extraPathPrefix = bin.absolutePath)
        assertEquals("adopt failed: ${res.output}", 0, res.code)
        assertEquals("-h $expectedCtx -- ${part.absolutePath}", log.readText().trim())
    }

    @Test
    fun `adopt command fails loudly when chcon fails under Enforcing and tolerates Permissive`() {
        val dir = Files.createTempDirectory("selinux-adopt-enforce").toFile().apply { deleteOnExit() }
        val binEnf = File(dir, "shims-enf").apply { mkdirs() }
        val binPerm = File(dir, "shims-perm").apply { mkdirs() }
        val part = File(dir, "user.tar.zst").apply { writeText("payload") }
        val ctx = "u:object_r:app_data_file:s0:c10,c20"

        for (b in listOf(binEnf, binPerm)) {
            writeShim(b, "ls", """printf '%s %s\n' '$ctx' '${dir.absolutePath}'""")
            writeShim(b, "chcon", "echo 'chcon failed' >&2; exit 1")
        }
        writeShim(binEnf, "getenforce", "echo Enforcing")
        writeShim(binPerm, "getenforce", "echo Permissive")

        val (uid, gid) = currentUidGid()
        val cmd = SELinux.buildAdoptAppPrivateFilesCommand(dir.absolutePath, listOf(part.absolutePath), uid, gid)

        val enfRes = runSh(cmd, extraPathPrefix = binEnf.absolutePath)
        assertNotEquals("Enforcing chcon failure must fail command", 0, enfRes.code)

        val permRes = runSh(cmd, extraPathPrefix = binPerm.absolutePath)
        assertEquals("Permissive chcon failure should not block: ${permRes.output}", 0, permRes.code)
    }

    @Test
    fun `adopt command skips chcon when SELinux is disabled (HACKED or question mark)`() {
        val dir = Files.createTempDirectory("selinux-adopt-disabled").toFile().apply { deleteOnExit() }
        val bin = File(dir, "shims").apply { mkdirs() }
        val log = File(dir, "chcon.log")
        val part = File(dir, "user.tar.zst").apply { writeText("payload") }

        writeShim(bin, "ls", """printf 'HACKED %s\n' '${dir.absolutePath}'""")
        writeShim(bin, "stat", "printf 'HACKED\\n'")
        writeShim(bin, "chcon", """echo called > '${log.absolutePath}'; exit 1""")

        val (uid, gid) = currentUidGid()
        val cmd = SELinux.buildAdoptAppPrivateFilesCommand(dir.absolutePath, listOf(part.absolutePath), uid, gid)
        val res = runSh(cmd, extraPathPrefix = bin.absolutePath)
        assertEquals("Disabled SELinux adopt failed: ${res.output}", 0, res.code)
        assertFalse("chcon must not be called for non-SELinux placeholder context", log.exists())
    }

    @Test
    fun `adopt command refuses symlinks and non-regular files before modifying target`() {
        val dir = Files.createTempDirectory("selinux-adopt-symlink").toFile().apply { deleteOnExit() }
        val target = File(dir, "secret.txt").apply { writeText("secret") }
        chmod(target, "644")
        val link = File(dir, "user.tar.zst.part.aaa")
        Files.createSymbolicLink(link.toPath(), target.toPath())

        val (uid, gid) = currentUidGid()
        val cmd = SELinux.buildAdoptAppPrivateFilesCommand(dir.absolutePath, listOf(link.absolutePath), uid, gid)
        val res = runSh(cmd)
        assertNotEquals("Symlink must be rejected", 0, res.code)
        assertTrue(res.output.contains("Refusing to adopt"))
        // Target permissions must remain untouched
        assertTrue(PosixFilePermission.OTHERS_READ in Files.getPosixFilePermissions(target.toPath()))

        // Directory target must also be rejected
        val sub = File(dir, "subdir").apply { mkdirs() }
        val dirRes = runSh(SELinux.buildAdoptAppPrivateFilesCommand(dir.absolutePath, listOf(sub.absolutePath), uid, gid))
        assertNotEquals("Directory must be rejected", 0, dirRes.code)
    }

    @Test
    fun `adopt command handles spaces and quotes in paths safely`() {
        val dir = Files.createTempDirectory("selinux adopt 'quoted'").toFile().apply { deleteOnExit() }
        val part = File(dir, "part 'one' two.tar.zst").apply { writeText("ok") }
        chmod(part, "000")

        val (uid, gid) = currentUidGid()
        val cmd = SELinux.buildAdoptAppPrivateFilesCommand(dir.absolutePath, listOf(part.absolutePath), uid, gid)
        val res = runSh(cmd)
        assertEquals("Quoted path adopt failed: ${res.output}", 0, res.code)
        assertEquals("ok", part.readText())
    }
}
