package com.xayah.core.service.util

import com.xayah.core.util.model.ShellResult
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

/**
 * 覆盖空归档 / 缺失归档防护（尤其在关闭压缩校验时）：
 * 1) CommonBackupUtil.evaluateArchiveTest 绝不能把 0 字节或不存在的归档判为成功；
 * 2) PackagesBackupUtil.finalizeCompressedArchive 绝不能为空归档或缺失归档落盘增量清单/校验和。
 */
class EmptyArchiveGuardTest {

    @Test
    fun `testArchive fails on missing archive when compression test is disabled`() = runBlocking {
        val deleted = mutableListOf<String>()
        var tarTestCalled = false

        val result = CommonBackupUtil.evaluateArchiveTest(
            src = "/backup/user.tar.zst",
            compressionTestEnabled = false,
            runTarTest = {
                tarTestCalled = true
                ShellResult(code = 0, input = emptyList(), out = emptyList())
            },
            exists = { false },
            calculateSize = { 0L },
            deleteRecursively = { deleted.add(it) },
        )

        assertFalse("missing archive must not succeed", result.isSuccess)
        assertEquals(-1, result.code)
        assertFalse("tar test must be skipped when disabled", tarTestCalled)
        assertTrue("missing archive should not trigger delete", deleted.isEmpty())
    }

    @Test
    fun `testArchive fails and deletes zero-byte archive when compression test is disabled`() = runBlocking {
        val deleted = mutableListOf<String>()
        var tarTestCalled = false

        val result = CommonBackupUtil.evaluateArchiveTest(
            src = "/backup/user.tar.zst",
            compressionTestEnabled = false,
            runTarTest = {
                tarTestCalled = true
                ShellResult(code = 0, input = emptyList(), out = emptyList())
            },
            exists = { true },
            calculateSize = { 0L },
            deleteRecursively = { deleted.add(it) },
        )

        assertFalse("zero-byte archive must not succeed", result.isSuccess)
        assertEquals(-1, result.code)
        assertFalse("tar test must be skipped when disabled", tarTestCalled)
        assertEquals(listOf("/backup/user.tar.zst"), deleted)
    }

    @Test
    fun `testArchive succeeds on non-empty archive when compression test is disabled`() = runBlocking {
        val deleted = mutableListOf<String>()

        val result = CommonBackupUtil.evaluateArchiveTest(
            src = "/backup/user.tar.zst",
            compressionTestEnabled = false,
            runTarTest = { ShellResult(code = -1, input = emptyList(), out = emptyList()) },
            exists = { true },
            calculateSize = { 4096L },
            deleteRecursively = { deleted.add(it) },
        )

        assertTrue("non-empty archive should succeed", result.isSuccess)
        assertEquals(0, result.code)
        assertTrue(deleted.isEmpty())
    }

    @Test
    fun `testArchive fails and deletes zero-byte archive even if tar test exits 0`() = runBlocking {
        val deleted = mutableListOf<String>()
        var tarTestCalled = false

        val result = CommonBackupUtil.evaluateArchiveTest(
            src = "/backup/data.tar.zst",
            compressionTestEnabled = true,
            runTarTest = {
                tarTestCalled = true
                ShellResult(code = 0, input = listOf("tar -tf"), out = emptyList())
            },
            exists = { true },
            calculateSize = { 0L },
            deleteRecursively = { deleted.add(it) },
        )

        assertTrue("tar test should run when enabled", tarTestCalled)
        assertFalse("zero-byte archive must fail even when tar -tf returns 0", result.isSuccess)
        assertEquals(-1, result.code)
        assertEquals(listOf("/backup/data.tar.zst"), deleted)
    }

    @Test
    fun `testArchive fails and deletes broken archive when tar test fails`() = runBlocking {
        val deleted = mutableListOf<String>()

        val result = CommonBackupUtil.evaluateArchiveTest(
            src = "/backup/data.tar.zst",
            compressionTestEnabled = true,
            runTarTest = { ShellResult(code = 2, input = listOf("tar -tf"), out = listOf("corrupt")) },
            exists = { true },
            calculateSize = { 1024L },
            deleteRecursively = { deleted.add(it) },
        )

        assertFalse(result.isSuccess)
        assertEquals(2, result.code)
        assertEquals(listOf("/backup/data.tar.zst"), deleted)
    }

    @Test
    fun `finalizeCompressedArchive rejects zero-byte archive and skips manifest write`() = runBlocking {
        var emptyLogged = false
        var manifestWritten = false

        val ok = PackagesBackupUtil.finalizeCompressedArchive(
            priorSuccess = true,
            dst = "/backup/user.tar.zst",
            exists = { true },
            calculateSize = { 0L },
            onEmpty = { emptyLogged = true },
            onValid = { manifestWritten = true },
        )

        assertFalse("zero-byte archive must fail finalization", ok)
        assertTrue("empty archive callback must run", emptyLogged)
        assertFalse("manifest/checksum must not be written for zero-byte archive", manifestWritten)
    }

    @Test
    fun `finalizeCompressedArchive rejects missing archive and skips manifest write`() = runBlocking {
        var emptyLogged = false
        var manifestWritten = false

        val ok = PackagesBackupUtil.finalizeCompressedArchive(
            priorSuccess = true,
            dst = "/backup/user.tar.zst",
            exists = { false },
            calculateSize = { 999L },
            onEmpty = { emptyLogged = true },
            onValid = { manifestWritten = true },
        )

        assertFalse("missing archive must fail finalization", ok)
        assertTrue("empty archive callback must run", emptyLogged)
        assertFalse("manifest/checksum must not be written for missing archive", manifestWritten)
    }

    @Test
    fun `finalizeCompressedArchive short-circuits when prior test failed`() = runBlocking {
        var emptyLogged = false
        var manifestWritten = false

        val ok = PackagesBackupUtil.finalizeCompressedArchive(
            priorSuccess = false,
            dst = "/backup/user.tar.zst",
            exists = { true },
            calculateSize = { 4096L },
            onEmpty = { emptyLogged = true },
            onValid = { manifestWritten = true },
        )

        assertFalse(ok)
        assertFalse(emptyLogged)
        assertFalse(manifestWritten)
    }

    @Test
    fun `finalizeCompressedArchive passes archive size on valid non-empty archive`() = runBlocking {
        var emptyLogged = false
        var recordedBytes = -1L

        val ok = PackagesBackupUtil.finalizeCompressedArchive(
            priorSuccess = true,
            dst = "/backup/user.tar.zst",
            exists = { true },
            calculateSize = { 8192L },
            onEmpty = { emptyLogged = true },
            onValid = { recordedBytes = it },
        )

        assertTrue(ok)
        assertFalse(emptyLogged)
        assertEquals(8192L, recordedBytes)
    }

    @Test
    fun `testArchive fails and deletes non-empty truncated archive on fatal exit codes when compression test is disabled`() = runBlocking {
        val fatalCodes = listOf(137, 70, 28, 141, 127, -1)
        for (exitCode in fatalCodes) {
            val deleted = mutableListOf<String>()
            var tarTestCalled = false
            var checksumOrManifestWritten = false

            val result = CommonBackupUtil.evaluateArchiveTest(
                src = "/backup/user.tar.zst",
                compressionTestEnabled = false,
                compressExitCode = exitCode,
                fatalCompressError = false,
                runTarTest = {
                    tarTestCalled = true
                    ShellResult(code = 0, input = emptyList(), out = emptyList())
                },
                exists = { true },
                calculateSize = { 65536L },
                deleteRecursively = { deleted.add(it) },
            )

            assertFalse("fatal exit code $exitCode must fail even with non-empty archive", result.isSuccess)
            assertEquals("fatal exit code $exitCode should be preserved", exitCode, result.code)
            assertFalse("tar test must not run on fatal exit code $exitCode", tarTestCalled)
            assertEquals("truncated archive must be deleted for exit code $exitCode", listOf("/backup/user.tar.zst"), deleted)

            val finalized = PackagesBackupUtil.finalizeCompressedArchive(
                priorSuccess = result.isSuccess,
                dst = "/backup/user.tar.zst",
                exists = { true },
                calculateSize = { 65536L },
                onEmpty = {},
                onValid = { checksumOrManifestWritten = true },
            )
            assertFalse("finalization must fail after fatal exit $exitCode", finalized)
            assertFalse("checksum/manifest must not be written after fatal exit $exitCode", checksumOrManifestWritten)
        }
    }

    @Test
    fun `testArchive fails without deleting when fatal exit leaves no archive on disk`() = runBlocking {
        val deleted = mutableListOf<String>()
        var tarTestCalled = false

        val result = CommonBackupUtil.evaluateArchiveTest(
            src = "/backup/user.tar.zst",
            compressionTestEnabled = false,
            compressExitCode = 137,
            runTarTest = {
                tarTestCalled = true
                ShellResult(code = 0, input = emptyList(), out = emptyList())
            },
            exists = { false },
            calculateSize = { 0L },
            deleteRecursively = { deleted.add(it) },
        )

        assertFalse(result.isSuccess)
        assertEquals(137, result.code)
        assertFalse(tarTestCalled)
        assertTrue("non-existent archive should not trigger delete", deleted.isEmpty())
    }

    @Test
    fun `testArchive fails and deletes non-empty archive on fatalCompressError even with tolerable or zero exit code`() = runBlocking {
        val cases = listOf(
            1 to 1,
            2 to 2,
            0 to -1,
        )
        for ((exitCode, expectedCode) in cases) {
            val deleted = mutableListOf<String>()
            var tarTestCalled = false

            val result = CommonBackupUtil.evaluateArchiveTest(
                src = "/backup/data.tar.zst",
                compressionTestEnabled = false,
                compressExitCode = exitCode,
                fatalCompressError = true,
                runTarTest = {
                    tarTestCalled = true
                    ShellResult(code = 0, input = emptyList(), out = emptyList())
                },
                exists = { true },
                calculateSize = { 4_294_967_295L },
                deleteRecursively = { deleted.add(it) },
            )

            assertFalse("fatalCompressError must fail for exitCode=$exitCode", result.isSuccess)
            assertEquals(expectedCode, result.code)
            assertFalse("tar test must not run when fatalCompressError=true", tarTestCalled)
            assertEquals(listOf("/backup/data.tar.zst"), deleted)
        }
    }

    @Test
    fun `testArchive forces tar test and deletes non-empty corrupt archive on GNU tar exit 1 or 2 when compression test is disabled`() = runBlocking {
        for (exitCode in listOf(1, 2)) {
            val deleted = mutableListOf<String>()
            var tarTestCalled = false
            var checksumOrManifestWritten = false

            val result = CommonBackupUtil.evaluateArchiveTest(
                src = "/backup/media.tar.zst",
                compressionTestEnabled = false,
                compressExitCode = exitCode,
                fatalCompressError = false,
                runTarTest = {
                    tarTestCalled = true
                    ShellResult(code = 2, input = listOf("zstd -d -c | tar -tf -"), out = listOf("premature end"))
                },
                exists = { true },
                calculateSize = { 131072L },
                deleteRecursively = { deleted.add(it) },
            )

            assertTrue("tar test must be forced for exit code $exitCode when disabled", tarTestCalled)
            assertFalse("corrupt archive with exit code $exitCode must fail", result.isSuccess)
            assertEquals(2, result.code)
            assertEquals(listOf("/backup/media.tar.zst"), deleted)
            assertTrue(
                "should log forced integrity test message",
                result.out.any { it.contains("forcing archive integrity test") },
            )

            val finalized = PackagesBackupUtil.finalizeCompressedArchive(
                priorSuccess = result.isSuccess,
                dst = "/backup/media.tar.zst",
                exists = { true },
                calculateSize = { 131072L },
                onEmpty = {},
                onValid = { checksumOrManifestWritten = true },
            )
            assertFalse(finalized)
            assertFalse("checksum/manifest must not be written for corrupt archive", checksumOrManifestWritten)
        }
    }

    @Test
    fun `testArchive forces tar test and preserves valid non-empty archive on GNU tar exit 1 or 2 when compression test is disabled`() = runBlocking {
        for (exitCode in listOf(1, 2)) {
            val deleted = mutableListOf<String>()
            var tarTestCalled = false
            var recordedBytes = -1L

            val result = CommonBackupUtil.evaluateArchiveTest(
                src = "/backup/media.tar.zst",
                compressionTestEnabled = false,
                compressExitCode = exitCode,
                fatalCompressError = false,
                runTarTest = {
                    tarTestCalled = true
                    ShellResult(code = 0, input = listOf("zstd -d -c | tar -tf -"), out = emptyList())
                },
                exists = { true },
                calculateSize = { 16384L },
                deleteRecursively = { deleted.add(it) },
            )

            assertTrue("tar test must be forced for exit code $exitCode when disabled", tarTestCalled)
            assertTrue("valid archive with tolerable exit code $exitCode must succeed", result.isSuccess)
            assertEquals(0, result.code)
            assertTrue("valid archive must be preserved", deleted.isEmpty())
            assertTrue(
                "should log forced integrity test message",
                result.out.any { it.contains("forcing archive integrity test") },
            )

            val finalized = PackagesBackupUtil.finalizeCompressedArchive(
                priorSuccess = result.isSuccess,
                dst = "/backup/media.tar.zst",
                exists = { true },
                calculateSize = { 16384L },
                onEmpty = {},
                onValid = { recordedBytes = it },
            )
            assertTrue(finalized)
            assertEquals(16384L, recordedBytes)
        }
    }

    @Test
    fun `testArchive forces tar test and deletes zero-byte archive on GNU tar exit 1 or 2 even if tar test exits 0`() = runBlocking {
        for (exitCode in listOf(1, 2)) {
            val deleted = mutableListOf<String>()
            var tarTestCalled = false

            val result = CommonBackupUtil.evaluateArchiveTest(
                src = "/backup/data.tar.zst",
                compressionTestEnabled = false,
                compressExitCode = exitCode,
                fatalCompressError = false,
                runTarTest = {
                    tarTestCalled = true
                    ShellResult(code = 0, input = listOf("tar -tf"), out = emptyList())
                },
                exists = { true },
                calculateSize = { 0L },
                deleteRecursively = { deleted.add(it) },
            )

            assertTrue("tar test must be forced for exit code $exitCode", tarTestCalled)
            assertFalse("zero-byte archive must fail even if forced tar test returns 0", result.isSuccess)
            assertEquals(-1, result.code)
            assertEquals(listOf("/backup/data.tar.zst"), deleted)
        }
    }

    @Test
    fun `testArchive skips tar test and succeeds on clean exit 0 with non-empty archive when compression test is disabled`() = runBlocking {
        val deleted = mutableListOf<String>()
        var tarTestCalled = false

        val result = CommonBackupUtil.evaluateArchiveTest(
            src = "/backup/user.tar.zst",
            compressionTestEnabled = false,
            compressExitCode = 0,
            fatalCompressError = false,
            runTarTest = {
                tarTestCalled = true
                ShellResult(code = -1, input = emptyList(), out = emptyList())
            },
            exists = { true },
            calculateSize = { 4096L },
            deleteRecursively = { deleted.add(it) },
        )

        assertFalse("tar test must be skipped on clean exit 0 when disabled", tarTestCalled)
        assertTrue(result.isSuccess)
        assertEquals(0, result.code)
        assertTrue(deleted.isEmpty())
    }

    @Test
    fun `testArchive fails and deletes non-empty truncated archive on fatal exit 137 when compression test is enabled`() = runBlocking {
        val deleted = mutableListOf<String>()
        var tarTestCalled = false

        val result = CommonBackupUtil.evaluateArchiveTest(
            src = "/backup/user.tar.zst",
            compressionTestEnabled = true,
            compressExitCode = 137,
            fatalCompressError = false,
            runTarTest = {
                tarTestCalled = true
                ShellResult(code = 0, input = listOf("tar -tf"), out = emptyList())
            },
            exists = { true },
            calculateSize = { 32768L },
            deleteRecursively = { deleted.add(it) },
        )

        assertFalse("tar test must not run on fatal exit 137 even when enabled", tarTestCalled)
        assertFalse(result.isSuccess)
        assertEquals(137, result.code)
        assertEquals(listOf("/backup/user.tar.zst"), deleted)
    }
}
