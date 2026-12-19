package com.xayah.core.util

import com.xayah.core.util.FileSnapshotChainUtil as Chain
import java.io.ByteArrayInputStream
import java.io.Closeable
import java.io.DataInputStream
import java.io.DataOutputStream
import java.io.File
import java.io.IOException
import java.io.InputStream
import java.io.RandomAccessFile

/** One scan record; cache capped at 64 records / 512 KiB encoded weight. Offsets stay on disk. */
class SnapshotScanDiskList private constructor(
    private val dataFile: File, private val indexFile: File, override val size: Int,
) : AbstractList<Chain.SnapshotEntry>(), PathSortedSnapshotEntries, Closeable {
    private val data = RandomAccessFile(dataFile, "r")
    private val offsets = try { RandomAccessFile(indexFile, "r") } catch (failure: Throwable) {
        data.close()
        throw failure
    }
    private val cache = LinkedHashMap<Int, Pair<Chain.SnapshotEntry, Int>>(64, .75f, true)
    private var cacheBytes = 0
    private var closed = false
    val diskBytes: Long get() = dataFile.length() + indexFile.length()

    @Synchronized override fun get(index: Int): Chain.SnapshotEntry {
        check(!closed) { "Snapshot scan list is closed" }
        if (index !in 0 until size) throw IndexOutOfBoundsException("index=$index size=$size")
        cache[index]?.let { return it.first }
        offsets.seek(index.toLong() * 16)
        val start = offsets.readLong()
        val length = offsets.readLong()
        if (start < 8 || length !in 1L..MAX_RECORD_BYTES.toLong() || start > data.length() - length) {
            throw IOException("Invalid snapshot scan offset: index=$index start=$start length=$length")
        }
        val bytes = ByteArray(length.toInt())
        data.seek(start)
        data.readFully(bytes)
        val entry = DataInputStream(ByteArrayInputStream(bytes)).use { input ->
            SnapshotScanStream.readRecord(input).also {
                if (input.read() != -1) throw IOException("Trailing indexed snapshot record: index=$index")
            }
        }
        if (bytes.size <= CACHE_BYTES) {
            cache[index] = entry to bytes.size
            cacheBytes += bytes.size
            while (cacheBytes > CACHE_BYTES || cache.size > CACHE_ENTRIES) {
                val iterator = cache.entries.iterator()
                cacheBytes -= iterator.next().value.second
                iterator.remove()
            }
        }
        return entry
    }

    @Synchronized override fun close() {
        if (closed) return
        closed = true
        cache.clear()
        cacheBytes = 0
        try { data.close() } finally {
            try { offsets.close() } finally { dataFile.delete(); indexFile.delete() }
        }
    }

    data class Result(val summary: SnapshotScanStream.Summary, val entries: SnapshotScanDiskList?)

    /** The Android adapter uses disk SQLite with a fixed cache and UTF-16BE sort keys. */
    interface IndexBuilder : Closeable {
        fun add(path: String, offset: Long, length: Long)
        fun writeSorted(indexFile: File): Long
    }

    companion object {
        const val CACHE_BYTES = 512 * 1024
        const val CACHE_ENTRIES = 64
        private const val MAX_RECORD_BYTES = 3 * SnapshotScanStream.MAX_TEXT_BYTES + 128

        /** Copy and validate one bounded stream; a failed scan never exposes its partial entries. */
        fun read(input: InputStream, directory: File, indexBuilder: IndexBuilder): Result {
            var dataFile: File? = null
            var indexFile: File? = null
            var keep = false
            var builderClosed = false
            try {
                require(directory.isDirectory || directory.mkdirs()) { "Cannot create snapshot scan cache: $directory" }
                dataFile = File.createTempFile("snapshot-scan-", ".data", directory)
                indexFile = File.createTempFile("snapshot-scan-", ".offsets", directory)
                val dataPath = dataFile
                val indexPath = indexFile
                dataPath.outputStream().buffered(SnapshotScanStream.BUFFER_BYTES).use {
                    input.copyTo(it, SnapshotScanStream.BUFFER_BYTES)
                }
                var pendingPath: String? = null
                var pendingOffset = 0L
                val summary = dataPath.inputStream().use { source ->
                    SnapshotScanStream.readIndexed(source) { entry, offset ->
                        pendingPath?.let { indexBuilder.add(it, pendingOffset, offset - pendingOffset) }
                        pendingPath = entry.path
                        pendingOffset = offset
                    }
                }
                pendingPath?.let { indexBuilder.add(it, pendingOffset, summary.entriesEndOffset - pendingOffset) }
                if (!summary.ok) return Result(summary, null)
                if (summary.entryCount > Int.MAX_VALUE) throw IOException("Snapshot scan entry count exceeds List limit: ${summary.entryCount}")
                val indexedCount = indexBuilder.writeSorted(indexPath)
                if (indexedCount != summary.entryCount || indexPath.length() != indexedCount * 16) {
                    throw IOException("Snapshot scan index count mismatch: expected=${summary.entryCount} actual=$indexedCount")
                }
                builderClosed = true
                indexBuilder.close()
                val list = SnapshotScanDiskList(dataPath, indexPath, summary.entryCount.toInt())
                keep = true
                return Result(summary, list)
            } finally {
                try { if (!builderClosed) indexBuilder.close() } finally {
                    if (!keep) { dataFile?.delete(); indexFile?.delete() }
                }
            }
        }
    }
}
