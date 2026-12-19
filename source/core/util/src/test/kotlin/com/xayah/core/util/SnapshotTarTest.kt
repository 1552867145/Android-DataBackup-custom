package com.xayah.core.util

import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.ByteArrayOutputStream
import java.io.File

class SnapshotTarTest {
    @get:Rule val tmp = TemporaryFolder()
    private val sha = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"

    private fun tar(path: String, type: Char = '0', payload: String = "abc"): ByteArray {
        val bytes = ByteArray(2048)
        path.toByteArray().copyInto(bytes)
        "00000000003".toByteArray().copyInto(bytes, 124)
        "        ".toByteArray().copyInto(bytes, 148)
        bytes[156] = type.code.toByte()
        "ustar  ".toByteArray().copyInto(bytes, 257)
        bytes.sumOf { it.toInt() and 255 }.toString(8).padStart(6, '0').toByteArray().copyInto(bytes, 148)
        bytes[154] = 0
        payload.toByteArray().copyInto(bytes, 512)
        return bytes
    }

    private fun extract(bytes: ByteArray, src: String, dst: String?, stage: File = tmp.newFolder()) {
        val plan = ByteArrayOutputStream()
        SnapshotTar.writePlan(plan, listOf(SnapshotTar.Member(src, 3, sha, dst)))
        SnapshotTar.extract(bytes.inputStream(), plan.toByteArray().inputStream(), stage)
    }

    @Test fun writesOnlyMappedDestination() {
        val stage = tmp.newFolder()
        extract(tar("a"), "a", "renamed/b", stage)
        assertEquals("abc", File(stage, "renamed/b").readText())
        assertFalse(File(stage, "a").exists())
        extract(tar("removed"), "removed", null, stage)
        assertFalse(File(stage, "removed").exists())
    }

    @Test fun rejectsUnsafeNamesAndSubstitution() {
        for (path in listOf("../outside", "/outside", "a/../../outside", "a//b", "C:/outside", "a\\b")) {
            assertTrue(runCatching { extract(tar(path), path, "out") }.isFailure)
            assertTrue(runCatching { extract(tar("a"), "a", path) }.isFailure)
        }
        assertTrue(runCatching { extract(tar("b"), "a", "a") }.isFailure)
    }

    @Test fun rejectsLinksDevicesAndExtensions() {
        for (flag in "1234567xgKS") {
            assertTrue(runCatching { extract(tar("a", flag), "a", "a") }.isFailure)
        }
    }

    @Test fun rejectsBadHeadersHashesTruncationAndExtraMembers() {
        for (bytes in listOf(tar("a").apply { this[60]++ }, tar("a", payload = "abd"),
            tar("a").copyOf(1800), tar("a") + tar("b"), tar("a").apply { this[600]++ })) {
            assertTrue(runCatching { extract(bytes, "a", null) }.isFailure)
        }
    }

    @Test fun failedPublishRollsBack() {
        val tree = tmp.newFolder()
        val dst = tmp.newFolder()
        val old = tmp.newFolder()
        File(tree, "file").writeText("new")
        File(dst, "file").writeText("original")
        val result = runCatching {
            SnapshotInstaller.publish(tree, dst, old, true, emptySet(), File::isDirectory) { from, to ->
                check(from.parentFile != tree) { "injected rename failure" }
                check(from.renameTo(to))
            }
        }
        assertTrue(result.isFailure)
        assertEquals("original", File(dst, "file").readText())
        assertEquals("new", File(tree, "file").readText())
        assertTrue(old.listFiles()!!.isEmpty())
    }

    @Test fun mergeAndCleanPreserveProtectedRoots() {
        for (clean in listOf(true, false)) {
            val tree = tmp.newFolder()
            val dst = tmp.newFolder()
            File(dst, "lib").writeText("protected")
            File(dst, "data").mkdir()
            File(dst, "data/old").writeText("old")
            File(tree, "data").mkdir()
            File(tree, "data/new").writeText("new")
            SnapshotInstaller.publish(tree, dst, tmp.newFolder(), clean, setOf("lib"), File::isDirectory)
            assertEquals("protected", File(dst, "lib").readText())
            assertEquals("new", File(dst, "data/new").readText())
            assertEquals(!clean, File(dst, "data/old").exists())
        }
    }

    @Test fun postProcessingFailureCanRestoreOriginalTree() {
        val tree = tmp.newFolder()
        val dst = tmp.newFolder()
        val old = tmp.newFolder()
        File(tree, "file").writeText("new")
        File(dst, "file").writeText("old")
        File(dst, "deleted").writeText("previous")
        val transaction = SnapshotInstaller.publish(tree, dst, old, true, emptySet(), File::isDirectory)
        assertEquals("new", File(dst, "file").readText())
        transaction.rollback()
        assertEquals("old", File(dst, "file").readText())
        assertEquals("previous", File(dst, "deleted").readText())
    }

    @Test fun verifyBeforeUploadAllowsNoWrites() {
        val plan = ByteArrayOutputStream()
        SnapshotTar.writePlan(plan, listOf(SnapshotTar.Member("a", 3, sha, null)))
        SnapshotTar.extract(tar("a").inputStream(), plan.toByteArray().inputStream(), null)
        assertTrue(runCatching {
            SnapshotTar.extract(tar("a", payload = "bad").inputStream(), plan.toByteArray().inputStream(), null)
        }.isFailure)
    }
}
