package com.xayah.core.util

import com.xayah.core.util.FileSnapshotChainUtil as Chain
import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.ByteArrayOutputStream
import java.io.DataOutputStream
import java.io.File
import java.nio.ByteBuffer

class SnapshotScanStreamTest {
    @get:Rule val tmp = TemporaryFolder()

    private fun entry(path: String, type: Chain.EntryType = Chain.EntryType.FILE) =
        Chain.SnapshotEntry(path, type, 10, -1, 0xfff, 123, 456,
            if (type == Chain.EntryType.SYMLINK) "/data/app/absolute" else null,
            if (type == Chain.EntryType.FILE) "a".repeat(64) else null, 23, 42, 123456789)

    private fun stream(entries: List<Chain.SnapshotEntry>, ok: Boolean = true) =
        ByteArrayOutputStream().apply {
            SnapshotScanStream.Writer(this).use { writer ->
                entries.forEach(writer::entry)
                writer.finish(ok, if (ok) null else "failure at path=x", 30, 2, 1, listOf("fifo/x"))
            }
        }.toByteArray()

    @Test fun roundTripPreservesAllMetadataAndTerminalSummary() {
        val expected = listOf(entry("目录/\uD83D\uDE00"), entry("empty", Chain.EntryType.DIR), entry("absolute", Chain.EntryType.SYMLINK))
        val actual = mutableListOf<Chain.SnapshotEntry>()
        val summary = SnapshotScanStream.read(stream(expected).inputStream()) { actual.add(it) }
        assertEquals(expected, actual)
        assertTrue(summary.ok)
        assertEquals(3L, summary.entryCount)
        assertEquals(30L, summary.hashedBytes)
        assertEquals(2, summary.reusedFiles)
        assertEquals(listOf("fifo/x"), summary.skippedSpecialExamples)
    }

    @Test fun truncatedMalformedCountAndTrailingStreamsNeverSucceed() {
        val valid = stream(listOf(entry("a")))
        val malformedCount = valid.clone().also { ByteBuffer.wrap(it, it.size - 8, 8).putLong(2) }
        val malformedLength = valid.clone().also { ByteBuffer.wrap(it, 9, 4).putInt(Int.MAX_VALUE) }
        val malformedMarker = valid.clone().also { it[8] = 99 }
        val malformedUtf8 = valid.clone().also { it[13] = 0xff.toByte() }
        for (bad in listOf(valid.copyOf(7), valid.copyOf(valid.size - 1), valid + byteArrayOf(1),
            malformedCount, malformedLength, malformedMarker, malformedUtf8)) {
            assertTrue(runCatching { SnapshotScanStream.read(bad.inputStream()) {} }.isFailure)
        }
    }

    private class Index : SnapshotScanDiskList.IndexBuilder {
        private data class Row(val path: String, val offset: Long, val length: Long)
        private val rows = mutableListOf<Row>()
        var closed = false
        override fun add(path: String, offset: Long, length: Long) {
            check(rows.none { it.path == path }) { "duplicate path=$path" }
            rows.add(Row(path, offset, length))
        }
        override fun writeSorted(indexFile: File): Long {
            DataOutputStream(indexFile.outputStream()).use { output ->
                rows.sortedBy { it.path }.forEach { output.writeLong(it.offset); output.writeLong(it.length) }
            }
            return rows.size.toLong()
        }
        override fun close() { closed = true }
    }

    @Test fun diskListSortsByJavaPathAndClosesAllFiles() {
        val folder = tmp.newFolder()
        val expected = listOf(entry("z"), entry("\uE000"), entry("a"), entry("\uD83D\uDE00"))
        val index = Index()
        val result = SnapshotScanDiskList.read(stream(expected).inputStream(), folder, index)
        assertTrue(index.closed)
        val entries = requireNotNull(result.entries)
        assertTrue(entries is PathSortedSnapshotEntries)
        assertEquals(expected.sortedBy { it.path }, entries.toList())
        assertEquals(expected.sortedBy { it.path }[2], entries[2])
        assertTrue(entries.diskBytes > 0)
        entries.close()
        entries.close()
        assertTrue(folder.listFiles().orEmpty().isEmpty())
        assertTrue(runCatching { entries[0] }.isFailure)
    }

    @Test fun failedOrCorruptScanExposesNoPrefixAndLeavesNoFiles() {
        for (bytes in listOf(stream(listOf(entry("a")), false), stream(listOf(entry("a"))).dropLast(1).toByteArray(),
            stream(listOf(entry("same"), entry("same"))))) {
            val folder = tmp.newFolder()
            val index = Index()
            val result = runCatching { SnapshotScanDiskList.read(bytes.inputStream(), folder, index) }
            result.getOrNull()?.let { assertFalse(it.summary.ok); assertNull(it.entries) }
            assertTrue(index.closed)
            assertTrue(folder.listFiles().orEmpty().isEmpty())
        }
    }
}

/** Run in an independent java -Xmx64m process after compiling unit-test sources. */
object SnapshotScanStreamLowHeapProbe {
    @JvmStatic fun main(args: Array<String>) {
        val file = File.createTempFile("snapshot-stream-500k-", ".bin")
        try {
            val hash = "a".repeat(64)
            val prefix = "long-path/" + "p".repeat(180) + "/"
            SnapshotScanStream.Writer(file.outputStream()).use { writer ->
                repeat(500_000) { index ->
                    writer.entry(Chain.SnapshotEntry(prefix + index, Chain.EntryType.FILE, 0, 0, 384, 1, 1,
                        contentSha256 = hash, dev = 1, inode = index.toLong(), mtimeNanos = 0))
                }
                writer.finish(true, null, 0, 0, 0, emptyList())
            }
            var count = 0L
            val summary = file.inputStream().use { SnapshotScanStream.read(it) { _ -> count++ } }
            check(summary.ok && count == 500_000L && summary.entryCount == count)
            println("PASS entries=$count streamBytes=${file.length()} maxHeapBytes=${Runtime.getRuntime().maxMemory()}")
        } finally { file.delete() }
    }
}
