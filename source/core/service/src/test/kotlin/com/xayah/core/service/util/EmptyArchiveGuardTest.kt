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
}
