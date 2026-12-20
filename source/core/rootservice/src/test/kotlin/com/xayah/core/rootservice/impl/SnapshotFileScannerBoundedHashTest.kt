package com.xayah.core.rootservice.impl

import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Test
import java.io.ByteArrayInputStream
import java.io.IOException

class SnapshotFileScannerBoundedHashTest {
    @Test
    fun `hashes exact expectedSize successfully`() {
        val payload = "hello world".toByteArray(Charsets.UTF_8)
        val input = ByteArrayInputStream(payload)
        val hex = SnapshotFileScanner.hashBounded(
            path = "/data/test.bin",
            expectedSize = payload.size.toLong(),
            buffer = ByteArray(4),
            readChunk = { buf, len -> input.read(buf, 0, len).coerceAtLeast(0) },
        )
        assertEquals("b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9", hex)
    }

    @Test
    fun `aborts immediately when growing file exceeds expectedSize`() {
        var reads = 0
        try {
            SnapshotFileScanner.hashBounded(
                path = "/data/growing.log",
                expectedSize = 10L,
                buffer = ByteArray(8),
                readChunk = { buf, len ->
                    reads++
                    buf.fill(0x41, 0, len)
                    len
                },
            )
            fail("Expected IOException for growing file")
        } catch (e: IOException) {
            assertTrue(e.message?.contains("grew") == true)
            assertTrue("Should abort after at most 2 reads, actual=$reads", reads <= 2)
        }
    }

    @Test
    fun `aborts when file is truncated before expectedSize`() {
        val input = ByteArrayInputStream("short".toByteArray(Charsets.UTF_8))
        try {
            SnapshotFileScanner.hashBounded(
                path = "/data/truncated.bin",
                expectedSize = 20L,
                buffer = ByteArray(8),
                readChunk = { buf, len -> input.read(buf, 0, len).coerceAtLeast(0) },
            )
            fail("Expected IOException for truncated file")
        } catch (e: IOException) {
            assertTrue(e.message?.contains("truncated") == true)
        }
    }
}
