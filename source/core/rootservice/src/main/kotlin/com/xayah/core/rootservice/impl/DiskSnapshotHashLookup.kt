package com.xayah.core.rootservice.impl

import android.util.Log
import com.xayah.core.util.SnapshotHashIndex
import com.xayah.core.util.SnapshotHashLookup
import java.io.BufferedInputStream
import java.io.BufferedOutputStream
import java.io.Closeable
import java.io.DataInputStream
import java.io.DataOutputStream
import java.io.File
import java.io.FileInputStream
import java.io.FileOutputStream
import java.io.InputStream
import java.io.RandomAccessFile
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.util.PriorityQueue
import java.util.UUID

/**
 * Closeable hash lookup used by RootService snapshot scans.
 *
 * Uses a pure-JVM external-sorted disk index (data file + 16-byte `(keyHash64, dataOffset)`
 * sorted index files for `path` and `(dev, inode)` with sparse in-memory block headers).
 *
 * Why not Android SQLiteDatabase:
 * On Android 13+ RootService processes, `SQLiteDatabase.openOrCreateDatabase` triggers
 * `SQLiteCompatibilityWalFlags` querying `Settings.Global`, which fails with `SecurityException`.
 * This pure-file index avoids Android framework/Settings dependencies completely, uses bounded
 * heap memory regardless of entry count (tested at 810k+ scale), and degrades gracefully to
 * full SHA-256 recomputation on I/O or format errors.
 */
internal interface CloseableSnapshotHashLookup : SnapshotHashLookup, Closeable

internal class DiskSnapshotHashLookup private constructor(
    private val workDir: File,
    private val dataFile: RandomAccessFile,
    private val pathIndex: SortedDiskIndex,
    private val identityIndex: SortedDiskIndex,
) : CloseableSnapshotHashLookup {
    private var closed = false
    private var degraded = false

    override fun lookup(path: String, size: Long, mtime: Long, dev: Long, inode: Long, nanos: Long): String? {
        if (degraded || closed || dev < 0L || inode <= 0L) return null
        return try {
            val pathHash = hashPath64(path)
            var matchedPathRecord: SnapshotHashIndex.Record? = null
            pathIndex.forEachOffset(pathHash) { offset ->
                val record = readRecordAt(offset)
                if (record.path == path) {
                    matchedPathRecord = record
                }
            }
            val byPath = matchedPathRecord
            if (byPath != null) {
                return byPath.hash.takeIf {
                    byPath.size == size &&
                        byPath.mtime == mtime &&
                        byPath.dev == dev &&
                        byPath.inode == inode &&
                        (byPath.nanos < 0L || byPath.nanos == nanos)
                }
            }

            val idHash = hashIdentity64(dev, inode)
            var matchedIdentityRecord: SnapshotHashIndex.Record? = null
            var matchCount = 0
            identityIndex.forEachOffset(idHash) { offset ->
                val record = readRecordAt(offset)
                if (record.dev == dev && record.inode == inode) {
                    matchCount++
                    if (matchCount == 1) {
                        matchedIdentityRecord = record
                    }
                }
            }
            // Multiple hard-link names make identity reuse ambiguous.
            if (matchCount != 1) return null
            val byId = matchedIdentityRecord ?: return null
            byId.hash.takeIf {
                byId.size == size &&
                    byId.mtime == mtime &&
                    (byId.nanos < 0L || byId.nanos == nanos)
            }
        } catch (_: Throwable) {
            // M16: degrade gracefully to full SHA-256 recomputation if the ephemeral index is corrupted.
            degraded = true
            null
        }
    }

    private fun readRecordAt(offset: Long): SnapshotHashIndex.Record {
        dataFile.seek(offset)
        val pathLen = dataFile.readInt()
        check(pathLen >= 0 && pathLen <= MAX_FIELD_BYTES) { "Invalid pathLen: $pathLen" }
        val pathBytes = ByteArray(pathLen)
        dataFile.readFully(pathBytes)
        val size = dataFile.readLong()
        val mtime = dataFile.readLong()
        val dev = dataFile.readLong()
        val inode = dataFile.readLong()
        val nanos = dataFile.readLong()
        val hashLen = dataFile.readInt()
        check(hashLen >= 0 && hashLen <= MAX_FIELD_BYTES) { "Invalid hashLen: $hashLen" }
        val hashBytes = ByteArray(hashLen)
        dataFile.readFully(hashBytes)
        return SnapshotHashIndex.Record(
            path = String(pathBytes, StandardCharsets.UTF_8),
            size = size,
            mtime = mtime,
            dev = dev,
            inode = inode,
            nanos = nanos,
            hash = String(hashBytes, StandardCharsets.UTF_8),
        )
    }

    override fun close() {
        if (!closed) {
            closed = true
            try {
                runCatching { pathIndex.close() }
                runCatching { identityIndex.close() }
                runCatching { dataFile.close() }
            } finally {
                deleteRecursivelyQuietly(workDir)
            }
        }
    }

    internal class SortedDiskIndex(
        private val raf: RandomAccessFile,
        private val count: Long,
        private val sparseKeys: LongArray,
    ) : Closeable {
        private val blockBuffer = ByteArray(SPARSE_STRIDE * ENTRY_BYTES)

        fun forEachOffset(targetHash: Long, visitor: (Long) -> Unit) {
            if (count <= 0L) return
            val firstIdx = lowerBound(targetHash)
            if (firstIdx >= count) return

            var idx = firstIdx
            while (idx < count) {
                val blockStart = (idx / SPARSE_STRIDE) * SPARSE_STRIDE
                val entriesInBlock = minOf(SPARSE_STRIDE.toLong(), count - blockStart).toInt()
                val byteLen = entriesInBlock * ENTRY_BYTES
                raf.seek(blockStart * ENTRY_BYTES)
                raf.readFully(blockBuffer, 0, byteLen)
                val bb = ByteBuffer.wrap(blockBuffer, 0, byteLen)
                var posInBlock = (idx - blockStart).toInt()
                bb.position(posInBlock * ENTRY_BYTES)
                while (posInBlock < entriesInBlock) {
                    val key = bb.getLong()
                    val offset = bb.getLong()
                    if (key > targetHash) return
                    if (key == targetHash) {
                        visitor(offset)
                    }
                    posInBlock++
                    idx++
                }
            }
        }

        private fun lowerBound(targetHash: Long): Long {
            // Binary search sparse block headers (each header is the first key in that block).
            var blockLo = 0
            var blockHi = sparseKeys.size - 1
            var candidateBlock = 0
            while (blockLo <= blockHi) {
                val mid = (blockLo + blockHi) ushr 1
                if (sparseKeys[mid] < targetHash) {
                    candidateBlock = mid
                    blockLo = mid + 1
                } else {
                    blockHi = mid - 1
                }
            }

            // Binary search within [candidateBlock] (or next block if all keys in candidateBlock < targetHash).
            val blockStart = candidateBlock.toLong() * SPARSE_STRIDE
            val entriesInBlock = minOf(SPARSE_STRIDE.toLong(), count - blockStart).toInt()
            val byteLen = entriesInBlock * ENTRY_BYTES
            raf.seek(blockStart * ENTRY_BYTES)
            raf.readFully(blockBuffer, 0, byteLen)
            val bb = ByteBuffer.wrap(blockBuffer, 0, byteLen)

            var lo = 0
            var hi = entriesInBlock
            while (lo < hi) {
                val mid = (lo + hi) ushr 1
                val midKey = bb.getLong(mid * ENTRY_BYTES)
                if (midKey < targetHash) {
                    lo = mid + 1
                } else {
                    hi = mid
                }
            }
            return blockStart + lo
        }

        override fun close() {
            raf.close()
        }
    }

    private class ExternalIndexBuilder(
        private val workDir: File,
        private val name: String,
        private val chunkSize: Int,
    ) {
        private var keys = LongArray(minOf(chunkSize, INITIAL_CHUNK_CAPACITY))
        private var offsets = LongArray(minOf(chunkSize, INITIAL_CHUNK_CAPACITY))
        private var size = 0
        private val runFiles = mutableListOf<File>()

        fun add(key: Long, offset: Long) {
            if (size == keys.size) {
                if (size >= chunkSize) {
                    flushRun()
                } else {
                    val nextCap = minOf(chunkSize, keys.size * 2)
                    keys = keys.copyOf(nextCap)
                    offsets = offsets.copyOf(nextCap)
                }
            }
            keys[size] = key
            offsets[size] = offset
            size++
        }

        private fun flushRun() {
            if (size == 0) return
            sortChunk(keys, offsets, 0, size - 1)
            val runFile = File(workDir, "$name-run-${runFiles.size}.idx")
            DataOutputStream(BufferedOutputStream(FileOutputStream(runFile), IO_BUFFER_BYTES)).use { out ->
                for (i in 0 until size) {
                    out.writeLong(keys[i])
                    out.writeLong(offsets[i])
                }
            }
            runFiles.add(runFile)
            size = 0
        }

        fun finish(): SortedDiskIndex {
            val finalFile = File(workDir, "$name.idx")
            if (runFiles.isEmpty()) {
                sortChunk(keys, offsets, 0, size - 1)
                val sparseCount = if (size == 0) 0 else ((size - 1) / SPARSE_STRIDE) + 1
                val sparseKeys = LongArray(sparseCount)
                DataOutputStream(BufferedOutputStream(FileOutputStream(finalFile), IO_BUFFER_BYTES)).use { out ->
                    for (i in 0 until size) {
                        if (i % SPARSE_STRIDE == 0) {
                            sparseKeys[i / SPARSE_STRIDE] = keys[i]
                        }
                        out.writeLong(keys[i])
                        out.writeLong(offsets[i])
                    }
                }
                val total = size.toLong()
                keys = LongArray(0)
                offsets = LongArray(0)
                return SortedDiskIndex(RandomAccessFile(finalFile, "r"), total, sparseKeys)
            }

            // Flush remaining in-memory entries as a final run, then k-way merge all runs.
            flushRun()
            keys = LongArray(0)
            offsets = LongArray(0)

            val readers = mutableListOf<RunReader>()
            val sparseList = ArrayList<Long>()
            var total = 0L
            try {
                val pq = PriorityQueue<RunReader> { a, b ->
                    val cmp = a.currentKey.compareTo(b.currentKey)
                    if (cmp != 0) cmp else a.currentOffset.compareTo(b.currentOffset)
                }
                for (run in runFiles) {
                    val reader = RunReader(run)
                    readers.add(reader)
                    if (reader.advance()) {
                        pq.add(reader)
                    }
                }

                DataOutputStream(BufferedOutputStream(FileOutputStream(finalFile), IO_BUFFER_BYTES)).use { out ->
                    while (pq.isNotEmpty()) {
                        val top = pq.poll()!!
                        if (total % SPARSE_STRIDE == 0L) {
                            sparseList.add(top.currentKey)
                        }
                        out.writeLong(top.currentKey)
                        out.writeLong(top.currentOffset)
                        total++
                        if (top.advance()) {
                            pq.add(top)
                        }
                    }
                }
            } finally {
                readers.forEach { runCatching { it.close() } }
                runFiles.forEach { runCatching { it.delete() } }
                runFiles.clear()
            }

            val sparseKeys = LongArray(sparseList.size) { sparseList[it] }
            return SortedDiskIndex(RandomAccessFile(finalFile, "r"), total, sparseKeys)
        }
    }

    private class RunReader(file: File) : Closeable {
        private val input = DataInputStream(BufferedInputStream(FileInputStream(file), RUN_READ_BUFFER_BYTES))
        private val totalEntries = file.length() / ENTRY_BYTES
        private var readEntries = 0L
        var currentKey: Long = 0L
            private set
        var currentOffset: Long = 0L
            private set

        fun advance(): Boolean {
            if (readEntries >= totalEntries) return false
            currentKey = input.readLong()
            currentOffset = input.readLong()
            readEntries++
            return true
        }

        override fun close() {
            input.close()
        }
    }

    companion object {
        private const val TAG = "SnapshotHashLookup"
        private const val PREFIX = "databackup-scan-index-"
        private const val ENTRY_BYTES = 16
        private const val SPARSE_STRIDE = 256
        private const val INITIAL_CHUNK_CAPACITY = 4096
        private const val IO_BUFFER_BYTES = 64 * 1024
        private const val RUN_READ_BUFFER_BYTES = 16 * 1024
        private const val MAX_FIELD_BYTES = 16 * 1024 * 1024
        internal const val DEFAULT_CHUNK_RECORDS = 100_000

        private val EMPTY_CLOSEABLE: CloseableSnapshotHashLookup = object : CloseableSnapshotHashLookup {
            override fun lookup(path: String, size: Long, mtime: Long, dev: Long, inode: Long, nanos: Long): String? = null
            override fun close() = Unit
        }

        private fun deleteRecursivelyQuietly(file: File) {
            runCatching {
                if (file.isDirectory) {
                    file.listFiles()?.forEach { deleteRecursivelyQuietly(it) }
                }
                file.delete()
            }
            // Also clean up legacy SQLite sidecar files if any exist.
            runCatching { File("${file.path}-journal").delete() }
            runCatching { File("${file.path}-wal").delete() }
            runCatching { File("${file.path}-shm").delete() }
        }

        /** Call only while the Root scan lock is held: no active scan index can be removed. */
        fun cleanAbandoned(directory: File) {
            directory.listFiles { _, name -> name.startsWith(PREFIX) }?.forEach { deleteRecursivelyQuietly(it) }
        }

        fun read(directory: File, input: InputStream, progress: (Long) -> Unit): CloseableSnapshotHashLookup =
            readInternal(
                directory = directory,
                input = input,
                progress = progress,
                chunkRecords = DEFAULT_CHUNK_RECORDS,
            )

        internal fun readInternal(
            directory: File,
            input: InputStream,
            progress: (Long) -> Unit,
            chunkRecords: Int = DEFAULT_CHUNK_RECORDS,
        ): CloseableSnapshotHashLookup {
            val effectiveChunk = chunkRecords.coerceAtLeast(1)
            val workDir = File(directory, "$PREFIX${UUID.randomUUID()}")
            if (!workDir.mkdirs()) {
                logWarn("Failed to create temp index directory ${workDir.path}; degrading to full SHA-256 recomputation", null)
                return EMPTY_CLOSEABLE
            }

            return try {
                val dataFile = File(workDir, "records.dat")
                val pathBuilder = ExternalIndexBuilder(workDir, "path", effectiveChunk)
                val idBuilder = ExternalIndexBuilder(workDir, "id", effectiveChunk)
                var records = 0L
                var offset = 0L

                DataOutputStream(BufferedOutputStream(FileOutputStream(dataFile), IO_BUFFER_BYTES)).use { out ->
                    SnapshotHashIndex.readRecords(input) { record ->
                        val pathBytes = record.path.toByteArray(StandardCharsets.UTF_8)
                        val hashBytes = record.hash.toByteArray(StandardCharsets.UTF_8)
                        val recordOffset = offset
                        out.writeInt(pathBytes.size)
                        out.write(pathBytes)
                        out.writeLong(record.size)
                        out.writeLong(record.mtime)
                        out.writeLong(record.dev)
                        out.writeLong(record.inode)
                        out.writeLong(record.nanos)
                        out.writeInt(hashBytes.size)
                        out.write(hashBytes)
                        offset += 4L + pathBytes.size + 40L + 4L + hashBytes.size

                        pathBuilder.add(hashPath64(record.path), recordOffset)
                        idBuilder.add(hashIdentity64(record.dev, record.inode), recordOffset)

                        records++
                        if (records % 1000L == 0L) progress(records)
                    }
                }
                progress(records)

                if (records == 0L) {
                    deleteRecursivelyQuietly(workDir)
                    return EMPTY_CLOSEABLE
                }

                val pathIndex = pathBuilder.finish()
                val idIndex = try {
                    idBuilder.finish()
                } catch (t: Throwable) {
                    runCatching { pathIndex.close() }
                    throw t
                }
                val raf = try {
                    RandomAccessFile(dataFile, "r")
                } catch (t: Throwable) {
                    runCatching { pathIndex.close() }
                    runCatching { idIndex.close() }
                    throw t
                }
                DiskSnapshotHashLookup(workDir, raf, pathIndex, idIndex)
            } catch (failure: Throwable) {
                deleteRecursivelyQuietly(workDir)
                logWarn("Failed to build disk snapshot hash index; degrading to full SHA-256 recomputation", failure)
                EMPTY_CLOSEABLE
            }
        }

        internal fun hashPath64(path: String): Long {
            var h = -3750763034362895579L // FNV-1a 64-bit offset basis (0xcbf29ce484222325)
            for (i in 0 until path.length) {
                h = h xor path[i].code.toLong()
                h *= 1099511628211L // FNV-1a 64-bit prime (0x100000001b3)
            }
            return mix64(h)
        }

        internal fun hashIdentity64(dev: Long, inode: Long): Long {
            return mix64(dev * -7046029254386353131L xor inode)
        }

        private fun mix64(z0: Long): Long {
            var z = z0
            z = (z xor (z ushr 33)) * -49064778989728563L
            z = (z xor (z ushr 33)) * -4265267296055464877L
            return z xor (z ushr 33)
        }

        /** Iterative dual-array quicksort (avoids stack overflow and object boxing). */
        private fun sortChunk(keys: LongArray, offsets: LongArray, left0: Int, right0: Int) {
            if (left0 >= right0) return
            val stack = IntArray(128)
            var top = 0
            stack[top++] = left0
            stack[top++] = right0
            while (top > 0) {
                val hi = stack[--top]
                val lo = stack[--top]
                if (hi - lo <= 16) {
                    insertionSort(keys, offsets, lo, hi)
                    continue
                }
                val mid = (lo + hi) ushr 1
                // Median-of-three pivot
                if (comparePair(keys[mid], offsets[mid], keys[lo], offsets[lo]) < 0) swap(keys, offsets, lo, mid)
                if (comparePair(keys[hi], offsets[hi], keys[lo], offsets[lo]) < 0) swap(keys, offsets, lo, hi)
                if (comparePair(keys[hi], offsets[hi], keys[mid], offsets[mid]) < 0) swap(keys, offsets, mid, hi)
                val pivotKey = keys[mid]
                val pivotOff = offsets[mid]

                var i = lo
                var j = hi
                while (i <= j) {
                    while (comparePair(keys[i], offsets[i], pivotKey, pivotOff) < 0) i++
                    while (comparePair(keys[j], offsets[j], pivotKey, pivotOff) > 0) j--
                    if (i <= j) {
                        swap(keys, offsets, i, j)
                        i++
                        j--
                    }
                }
                // Push larger partition first to bound stack depth to O(log N)
                if (j - lo > hi - i) {
                    if (lo < j) {
                        stack[top++] = lo
                        stack[top++] = j
                    }
                    if (i < hi) {
                        stack[top++] = i
                        stack[top++] = hi
                    }
                } else {
                    if (i < hi) {
                        stack[top++] = i
                        stack[top++] = hi
                    }
                    if (lo < j) {
                        stack[top++] = lo
                        stack[top++] = j
                    }
                }
            }
        }

        private fun insertionSort(keys: LongArray, offsets: LongArray, lo: Int, hi: Int) {
            for (i in (lo + 1)..hi) {
                val k = keys[i]
                val o = offsets[i]
                var j = i - 1
                while (j >= lo && comparePair(keys[j], offsets[j], k, o) > 0) {
                    keys[j + 1] = keys[j]
                    offsets[j + 1] = offsets[j]
                    j--
                }
                keys[j + 1] = k
                offsets[j + 1] = o
            }
        }

        private fun comparePair(k1: Long, o1: Long, k2: Long, o2: Long): Int {
            val c = k1.compareTo(k2)
            return if (c != 0) c else o1.compareTo(o2)
        }

        private fun swap(keys: LongArray, offsets: LongArray, i: Int, j: Int) {
            val tk = keys[i]
            keys[i] = keys[j]
            keys[j] = tk
            val to = offsets[i]
            offsets[i] = offsets[j]
            offsets[j] = to
        }

        private fun logWarn(message: String, failure: Throwable?) {
            runCatching {
                if (failure != null) Log.w(TAG, message, failure) else Log.w(TAG, message)
            }
        }
    }
}
