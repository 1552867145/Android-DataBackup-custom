package com.xayah.core.util

import com.google.gson.Gson
import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.ByteArrayOutputStream
import java.io.File
import java.security.MessageDigest

class SnapshotTarVerificationTest {
    @get:Rule val tmp = TemporaryFolder()

    private fun hash(content: ByteArray) = MessageDigest.getInstance("SHA-256").digest(content)
        .joinToString("") { "%02x".format(it.toInt() and 255) }
    private fun member(path: String, content: String, destination: String? = null) =
        SnapshotTar.Member(path, content.toByteArray().size.toLong(), hash(content.toByteArray()), destination)
    private fun plan(members: List<SnapshotTar.Member>) = ByteArrayOutputStream().also {
        SnapshotTar.writePlan(it, members)
    }.toByteArray()
    private fun header(name: String, size: Int, type: Char = '0'): ByteArray = ByteArray(512).apply {
        name.toByteArray().take(100).toByteArray().copyInto(this)
        size.toString(8).padStart(11, '0').toByteArray().copyInto(this, 124)
        "        ".toByteArray().copyInto(this, 148)
        this[156] = type.code.toByte()
        "ustar  ".toByteArray().copyInto(this, 257)
        sumOf { it.toInt() and 255 }.toString(8).padStart(6, '0').toByteArray().copyInto(this, 148)
        this[154] = 0
    }
    private fun archive(vararg members: Pair<String, String>) = ByteArrayOutputStream().also { out ->
        for ((name, text) in members) {
            val content = text.toByteArray()
            if (name.toByteArray().size > 100) {
                val longName = name.toByteArray() + byteArrayOf(0)
                out.write(header("././@LongLink", longName.size, 'L'))
                out.write(longName)
                out.write(ByteArray((512 - longName.size % 512) % 512))
            }
            out.write(header(name, content.size))
            out.write(content)
            out.write(ByteArray((512 - content.size % 512) % 512))
        }
        out.write(ByteArray(1024))
    }.toByteArray()
    private fun verify(archive: ByteArray, members: List<SnapshotTar.Member>) =
        SnapshotTar.verify(archive.inputStream(), plan(members).inputStream())

    @Test fun reportsAllHashChangesOnlyAfterCompleteStructuralVerification() {
        val expected = listOf(member("MicroMsg/x/AppBrandComm.db.ini", "abc"), member(".vfs/fs.bin", "old"),
            member("unchanged", "keep"))
        val result = verify(archive("MicroMsg/x/AppBrandComm.db.ini" to "abd", ".vfs/fs.bin" to "new",
            "unchanged" to "keep"), expected)
        assertFalse(result.matches)
        assertFalse(result.ok)
        assertEquals(3, result.verifiedMembers)
        assertEquals(10L, result.verifiedBytes)
        assertEquals(listOf("MicroMsg/x/AppBrandComm.db.ini", ".vfs/fs.bin"), result.changes.map { it.path })
        assertEquals(expected[0].sha256, result.changes[0].expectedSha256)
        assertEquals(hash("abd".toByteArray()), result.changes[0].actualSha256)
        assertEquals(result, Gson().fromJson(Gson().toJson(result), SnapshotTar.VerificationResult::class.java))
    }

    @Test fun sizeChangesUseActualTarSizeAndDoNotMisalignLaterMembers() {
        val expected = listOf(member("grown", "a"), member("shrunk", "very long original"), member("tail", "final"))
        val result = verify(archive("grown" to "x".repeat(1025), "shrunk" to "", "tail" to "final"), expected)
        assertEquals(3, result.verifiedMembers)
        assertEquals(1030L, result.verifiedBytes)
        assertEquals(listOf("grown", "shrunk"), result.changes.map { it.path })
        assertEquals(1L, result.changes[0].expectedSize)
        assertEquals(1025L, result.changes[0].actualSize)
        assertEquals(0L, result.changes[1].actualSize)
        assertTrue(runCatching { SnapshotTar.extract(archive("grown" to "long").inputStream(),
            plan(listOf(expected[0])).inputStream(), null) }.isFailure)
    }

    @Test fun structureErrorsRemainFatalEvenAfterAnEarlierContentChange() {
        val members = listOf(member("first", "old"), member("second", "same"))
        val valid = archive("first" to "new", "second" to "same")
        val variants = listOf(valid.copyOf(valid.size - 1), valid.copyOf(1300),
            valid.clone().apply { this[1024 + 60]++ },
            valid.clone().apply { this[600] = 1 }, valid + archive("extra" to "data"),
            archive("first" to "new", "substitution" to "same"))
        for (bad in variants) assertTrue("corrupt archive returned retry changes", runCatching { verify(bad, members) }.isFailure)
        val link = archive("first" to "new")
        header("second", 4, '2').copyInto(link, 0)
        assertTrue(runCatching { verify(link, listOf(member("second", "same"))) }.isFailure)
    }

    @Test fun unsafeDuplicateOrMalformedExpectedNamesAreFatal() {
        for (path in listOf("../outside", "/absolute", "a//b")) {
            assertTrue(runCatching { verify(archive(path to "abc"), listOf(member(path, "abc"))) }.isFailure)
        }
        assertTrue(runCatching { verify(archive("a" to "abc", "a" to "abc"),
            listOf(member("a", "abc"), member("a", "abc"))) }.isFailure)
        assertTrue(runCatching { verify(archive("a" to "abc"), listOf(member("a", "abc").copy(sha256 = "invalid"))) }.isFailure)
    }

    @Test fun longNamesAndVerifyDestinationsPerformZeroWrites() {
        val path = "folder/" + "a".repeat(180)
        val forbidden = File(tmp.newFolder(), "must-not-be-created")
        val result = verify(archive(path to "abc"), listOf(member(path, "abc", forbidden.absolutePath)))
        assertTrue(result.matches)
        assertEquals(1, result.verifiedMembers)
        assertEquals(3L, result.verifiedBytes)
        assertFalse(forbidden.exists())
        val noMembers = verify(archive(), emptyList())
        assertTrue(noMembers.matches)
        assertEquals(0L, noMembers.verifiedBytes)
    }

    @Test fun boundedFreshPlanVerificationRequiresCanonicalUniqueOrder() {
        val members = listOf(member("a", "abc"), member("b", "def"))
        val result = SnapshotTar.verifySortedPlan(archive("a" to "abc", "b" to "def").inputStream(),
            plan(members).inputStream())
        assertTrue(result.matches)
        assertEquals(2, result.verifiedMembers)
        for (names in listOf(listOf("b", "a"), listOf("a", "a"))) {
            assertTrue(runCatching {
                SnapshotTar.verifySortedPlan(archive(*names.map { it to "abc" }.toTypedArray()).inputStream(),
                    plan(names.map { member(it, "abc") }).inputStream())
            }.isFailure)
        }
    }
}
