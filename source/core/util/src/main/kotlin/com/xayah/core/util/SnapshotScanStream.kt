package com.xayah.core.util

import com.xayah.core.util.FileSnapshotChainUtil as Chain
import java.io.Closeable
import java.io.DataInputStream
import java.io.DataInput
import java.io.DataOutputStream
import java.io.EOFException
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import java.nio.ByteBuffer
import java.nio.CharBuffer
import java.nio.charset.CodingErrorAction

/** The scan's file descriptor carries records, never one marshalled Parcel or JSON document. */
object SnapshotScanStream {
    private const val MAGIC = 0x44534253 // DSBS
    private const val VERSION = 1
    private const val ENTRY = 1
    private const val SUMMARY = 2
    const val BUFFER_BYTES = 64 * 1024
    const val MAX_TEXT_BYTES = 1024 * 1024
    private const val MAX_ERROR_CHARS = 64 * 1024
    private const val MAX_EXAMPLES = 5

    data class Summary(
        val ok: Boolean, val error: String?, val hashedBytes: Long, val reusedFiles: Int,
        val skippedSpecialFiles: Int, val skippedSpecialExamples: List<String>, val entryCount: Long,
        val entriesEndOffset: Long = 0,
    )

    class Writer(output: OutputStream) : Closeable {
        private val data = DataOutputStream(output.buffered(BUFFER_BYTES))
        var entryCount = 0L
            private set
        private var finished = false

        init { data.writeInt(MAGIC); data.writeInt(VERSION) }

        fun entry(value: Chain.SnapshotEntry) {
            check(!finished) { "Snapshot scan stream is finished" }
            // Validate all variable-size fields before starting a record. A failed record
            // must not make the terminal failure summary look like file content.
            val path = encoded(value.path)
            val target = value.symlinkTarget?.let(::encoded)
            val hash = value.contentSha256?.let(::encoded)
            data.writeByte(ENTRY)
            writeBytes(data, path)
            data.writeByte(value.type.ordinal)
            data.writeLong(value.size)
            data.writeLong(value.mtime)
            data.writeInt(value.mode)
            data.writeInt(value.uid)
            data.writeInt(value.gid)
            writeBytes(data, target)
            writeBytes(data, hash)
            data.writeLong(value.dev)
            data.writeLong(value.inode)
            data.writeLong(value.mtimeNanos)
            entryCount++
        }

        fun finish(ok: Boolean, error: String?, hashedBytes: Long, reusedFiles: Int,
            skippedSpecialFiles: Int, skippedSpecialExamples: List<String>) {
            check(!finished) { "Snapshot scan stream is finished" }
            require(hashedBytes >= 0 && reusedFiles >= 0 && skippedSpecialFiles >= 0) { "Invalid scan statistics" }
            val errorBytes = error?.take(MAX_ERROR_CHARS)?.let(::encoded)
            val examples = skippedSpecialExamples.take(MAX_EXAMPLES).map { encoded(it) }
            data.writeByte(SUMMARY)
            data.writeBoolean(ok)
            writeBytes(data, errorBytes)
            data.writeLong(hashedBytes)
            data.writeInt(reusedFiles)
            data.writeInt(skippedSpecialFiles)
            data.writeInt(examples.size)
            examples.forEach { writeBytes(data, it) }
            data.writeLong(entryCount)
            data.flush()
            finished = true
        }

        override fun close() = data.close()
    }

    /** Keep only one bounded record in this parser; the caller chooses whether to retain it. */
    fun read(input: InputStream, onEntry: (Chain.SnapshotEntry) -> Unit): Summary =
        readIndexed(input) { entry, _ -> onEntry(entry) }

    fun readIndexed(input: InputStream, onEntry: (Chain.SnapshotEntry, Long) -> Unit): Summary {
        val counted = CountingInput(input.buffered(BUFFER_BYTES))
        val data = DataInputStream(counted)
        try {
            if (data.readInt() != MAGIC || data.readInt() != VERSION) {
                throw IOException("Unsupported snapshot scan stream; restart Root service after upgrading")
            }
            var count = 0L
            while (true) {
                val recordOffset = counted.count
                when (val kind = data.readUnsignedByte()) {
                    ENTRY -> {
                        onEntry(readEntryBody(data), recordOffset)
                        count++
                    }
                    SUMMARY -> {
                        val ok = data.readBoolean()
                        val error = readText(data)
                        val hashedBytes = data.readLong()
                        val reusedFiles = data.readInt()
                        val skipped = data.readInt()
                        val exampleCount = data.readInt()
                        if (hashedBytes < 0 || reusedFiles < 0 || skipped < 0 || exampleCount !in 0..MAX_EXAMPLES) {
                            throw IOException("Invalid snapshot scan statistics: entries=$count examples=$exampleCount")
                        }
                        val examples = List(exampleCount) { requireNotNull(readText(data)) { "Null scan example" } }
                        val declaredCount = data.readLong()
                        if (declaredCount != count) throw IOException("Snapshot scan count mismatch: actual=$count expected=$declaredCount")
                        if (data.read() != -1) throw IOException("Trailing snapshot scan stream content: entries=$count")
                        if (ok && error != null) throw IOException("Successful snapshot scan has an error: $error")
                        return Summary(ok, error, hashedBytes, reusedFiles, skipped, examples, count, recordOffset)
                    }
                    else -> throw IOException("Invalid snapshot scan record: actual=$kind entries=$count")
                }
            }
        } catch (failure: EOFException) {
            throw IOException("Truncated snapshot scan stream; no successful terminal summary", failure)
        }
    }

    internal fun readRecord(data: DataInput): Chain.SnapshotEntry {
        if (data.readUnsignedByte() != ENTRY) throw IOException("Invalid indexed snapshot scan record")
        return readEntryBody(data)
    }

    private fun readEntryBody(data: DataInput): Chain.SnapshotEntry {
        val path = requireNotNull(readText(data)) { "Null snapshot scan path" }
        val typeCode = data.readUnsignedByte()
        val type = Chain.EntryType.entries.getOrNull(typeCode)
            ?: throw IOException("Invalid snapshot scan type: path=$path actual=$typeCode")
        return Chain.SnapshotEntry(path, type, data.readLong(), data.readLong(), data.readInt(),
            data.readInt(), data.readInt(), readText(data), readText(data),
            data.readLong(), data.readLong(), data.readLong())
    }

    private fun encoded(value: String): ByteArray {
        require(value.length <= MAX_TEXT_BYTES) { "Snapshot scan text too large: characters=${value.length} limit=$MAX_TEXT_BYTES" }
        val bytes = Charsets.UTF_8.newEncoder().onMalformedInput(CodingErrorAction.REPORT)
            .onUnmappableCharacter(CodingErrorAction.REPORT).encode(CharBuffer.wrap(value))
        require(bytes.remaining() <= MAX_TEXT_BYTES) { "Snapshot scan text too large: bytes=${bytes.remaining()} limit=$MAX_TEXT_BYTES" }
        return ByteArray(bytes.remaining()).also { bytes.get(it) }
    }

    private fun writeBytes(data: DataOutputStream, value: ByteArray?) {
        data.writeInt(value?.size ?: -1)
        value?.let(data::write)
    }

    private fun readText(data: DataInput): String? {
        val length = data.readInt()
        if (length == -1) return null
        if (length !in 0..MAX_TEXT_BYTES) throw IOException("Invalid snapshot scan text length: actual=$length limit=$MAX_TEXT_BYTES")
        val bytes = ByteArray(length)
        data.readFully(bytes)
        return Charsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
            .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes)).toString()
    }

    private class CountingInput(private val input: InputStream) : InputStream() {
        var count = 0L
            private set
        override fun read(): Int = input.read().also { if (it >= 0) count++ }
        override fun read(bytes: ByteArray, offset: Int, length: Int): Int =
            input.read(bytes, offset, length).also { if (it > 0) count += it }
    }
}
