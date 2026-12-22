package com.xayah.core.util

import com.google.gson.Gson
import com.google.gson.JsonObject
import com.google.gson.JsonParser
import java.io.BufferedReader
import java.io.BufferedWriter
import java.io.File
import java.io.FileInputStream
import java.io.FileOutputStream
import java.io.InputStreamReader
import java.io.OutputStreamWriter
import java.io.RandomAccessFile
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path

/** Publish a checked tree on the same filesystem, retaining Android's package directory inode. */
object SnapshotInstaller {
    const val JOURNAL_FILE_NAME = "install-journal.jsonl"
    private const val JOURNAL_VERSION = 1
    internal const val STREAM_BUFFER_SIZE = 64 * 1024
    internal const val DEFAULT_REVERSE_READ_CHUNK_SIZE = 64 * 1024
    internal const val DIRECTORY_METADATA_BATCH_SIZE = 128
    private val gson = Gson()

    enum class JournalState {
        PUBLISHING,
        PUBLISHED,
        COMMITTED,
        ROLLED_BACK,
    }

    data class DirectoryMetadata(
        val path: String,
        val size: Long,
        val mtime: Long,
        val mode: Int,
        val uid: Int,
        val gid: Int,
    )

    data class MoveRecord(
        val from: String,
        val to: String,
    )

    data class JournalHeader(
        val stage: String,
        val target: String,
        val old: String,
        val tree: String,
        val clean: Boolean,
    )

    data class JournalSummary(
        val stage: String,
        val target: String,
        val old: String,
        val tree: String,
        val clean: Boolean,
        val state: JournalState,
        val moveCount: Long,
        val directoryCount: Long,
    )

    private class ReverseLineBuffer(
        initialCapacity: Int = 256,
        private val maxRetainedCapacity: Int = DEFAULT_REVERSE_READ_CHUNK_SIZE,
    ) {
        private var data = ByteArray(initialCapacity)
        var size: Int = 0
            private set

        fun appendReversedSlice(src: ByteArray, fromInclusive: Int, toExclusive: Int) {
            val count = toExclusive - fromInclusive
            if (count <= 0) return
            val required = size + count
            require(required >= 0) { "Journal line exceeds maximum supported byte length" }
            ensureCapacity(required)
            var dst = size
            for (i in toExclusive - 1 downTo fromInclusive) {
                data[dst++] = src[i]
            }
            size = dst
        }

        fun decodeAndReset(stripTrailingCr: Boolean): String {
            val start = if (stripTrailingCr && size > 0 && data[0] == '\r'.code.toByte()) 1 else 0
            val len = size - start
            val result = if (len == 0) {
                ""
            } else {
                var lo = start
                var hi = size - 1
                while (lo < hi) {
                    val tmp = data[lo]
                    data[lo] = data[hi]
                    data[hi] = tmp
                    lo++
                    hi--
                }
                String(data, start, len, Charsets.UTF_8)
            }
            size = 0
            if (data.size > maxRetainedCapacity) {
                data = ByteArray(256)
            }
            return result
        }

        private fun ensureCapacity(required: Int) {
            if (required <= data.size) return
            var next = data.size
            while (next < required) {
                next = if (next > Int.MAX_VALUE / 2) required else next * 2
            }
            data = data.copyOf(next)
        }
    }

    internal class JournalWriter(private val file: File) : AutoCloseable {
        init {
            trimIncompleteTail(file)
        }
        private val stream = FileOutputStream(file, true)
        private val writer = BufferedWriter(OutputStreamWriter(stream, Charsets.UTF_8))

        private fun trimIncompleteTail(target: File) {
            if (!target.exists() || target.length() == 0L) return
            RandomAccessFile(target, "rw").use { raf ->
                val len = raf.length()
                raf.seek(len - 1L)
                if (raf.read() == '\n'.code) return
                val buf = ByteArray(4096)
                var pos = len - 1L
                while (pos > 0L) {
                    val toRead = minOf(buf.size.toLong(), pos).toInt()
                    pos -= toRead
                    raf.seek(pos)
                    raf.readFully(buf, 0, toRead)
                    for (i in toRead - 1 downTo 0) {
                        if (buf[i] == '\n'.code.toByte()) {
                            raf.setLength(pos + i + 1L)
                            raf.fd.sync()
                            return
                        }
                    }
                }
                raf.setLength(0L)
                raf.fd.sync()
            }
        }

        fun writeHeader(stage: File, target: File, old: File, tree: File, clean: Boolean) {
            val obj = JsonObject().apply {
                addProperty("type", "HEADER")
                addProperty("version", JOURNAL_VERSION)
                addProperty("stage", stage.path)
                addProperty("target", target.path)
                addProperty("old", old.path)
                addProperty("tree", tree.path)
                addProperty("clean", clean)
            }
            appendSync(obj)
        }

        fun writeDirectoryMetadata(meta: DirectoryMetadata) {
            val obj = JsonObject().apply {
                addProperty("type", "DIR_META")
                addProperty("path", meta.path)
                addProperty("size", meta.size)
                addProperty("mtime", meta.mtime)
                addProperty("mode", meta.mode)
                addProperty("uid", meta.uid)
                addProperty("gid", meta.gid)
            }
            appendSync(obj)
        }

        fun writeMove(from: File, to: File) {
            val obj = JsonObject().apply {
                addProperty("type", "MOVE")
                addProperty("from", from.path)
                addProperty("to", to.path)
            }
            appendSync(obj)
        }

        fun writeState(state: JournalState) {
            val obj = JsonObject().apply {
                addProperty("type", state.name)
            }
            appendSync(obj)
        }

        private fun appendSync(obj: JsonObject) {
            writer.write(gson.toJson(obj))
            writer.newLine()
            writer.flush()
            stream.fd.sync()
        }

        override fun close() {
            writer.close()
        }
    }

    class Pending internal constructor(
        private val undo: List<Pair<File, File>>,
        private val rename: (File, File) -> Unit,
        private val old: File,
        private val exists: (File) -> Boolean = ::defaultExists,
        val journalFile: File? = null,
    ) {
        private var rolledBack = false

        fun rollback() {
            if (rolledBack) return
            if (journalFile != null) {
                check(journalFile.isFile) {
                    "Rollback journal missing: ${journalFile.path}. Originals retained at $old"
                }
                rollbackMovesFromJournal(journalFile, old, exists, rename)
            } else if (undo.isNotEmpty()) {
                val processor = ReverseMoveRollbackProcessor(old, exists, rename)
                for (i in undo.lastIndex downTo 0) {
                    val (to, from) = undo[i]
                    processor.onMoveReversed(MoveRecord(from.path, to.path))
                }
                processor.finish()
            }
            rolledBack = true
        }

        fun markCommitted() {
            journalFile?.let { appendJournalState(it, JournalState.COMMITTED) }
        }

        fun markRolledBack() {
            journalFile?.let { appendJournalState(it, JournalState.ROLLED_BACK) }
        }
    }

    fun defaultExists(file: File): Boolean = Files.exists(file.toPath(), LinkOption.NOFOLLOW_LINKS)

    fun appendJournalState(journalFile: File, state: JournalState) {
        JournalWriter(journalFile).use { it.writeState(state) }
    }

    private fun JsonObject.requireString(name: String): String {
        val element = get(name)
        require(element != null && element.isJsonPrimitive && element.asJsonPrimitive.isString) {
            "Missing or invalid string field '$name'"
        }
        return element.asString
    }

    private fun JsonObject.requireBoolean(name: String): Boolean {
        val element = get(name)
        require(element != null && element.isJsonPrimitive && element.asJsonPrimitive.isBoolean) {
            "Missing or invalid boolean field '$name'"
        }
        return element.asBoolean
    }

    private fun JsonObject.requireInt(name: String): Int {
        val element = get(name)
        require(element != null && element.isJsonPrimitive && element.asJsonPrimitive.isNumber) {
            "Missing or invalid integer field '$name'"
        }
        return element.asInt
    }

    private fun JsonObject.requireLong(name: String): Long {
        val element = get(name)
        require(element != null && element.isJsonPrimitive && element.asJsonPrimitive.isNumber) {
            "Missing or invalid long field '$name'"
        }
        return element.asLong
    }

    private fun JsonObject.optionalString(name: String): String? {
        val element = get(name) ?: return null
        return if (element.isJsonPrimitive && element.asJsonPrimitive.isString) element.asString else null
    }

    private fun parseHeader(obj: JsonObject): JournalHeader {
        val version = obj.requireInt("version")
        require(version == JOURNAL_VERSION) { "Unsupported journal version: $version" }
        return JournalHeader(
            stage = obj.requireString("stage"),
            target = obj.requireString("target"),
            old = obj.requireString("old"),
            tree = obj.requireString("tree"),
            clean = obj.requireBoolean("clean"),
        )
    }

    private fun parseDirectoryMetadata(obj: JsonObject): DirectoryMetadata = DirectoryMetadata(
        path = obj.requireString("path"),
        size = obj.requireLong("size"),
        mtime = obj.requireLong("mtime"),
        mode = obj.requireInt("mode"),
        uid = obj.requireInt("uid"),
        gid = obj.requireInt("gid"),
    )

    private fun parseMoveRecord(obj: JsonObject): MoveRecord = MoveRecord(
        from = obj.requireString("from"),
        to = obj.requireString("to"),
    )

    private inline fun forEachLineForward(
        file: File,
        onLine: (index: Long, rawLine: String, isLastLine: Boolean) -> Boolean,
    ) {
        BufferedReader(InputStreamReader(FileInputStream(file), Charsets.UTF_8), STREAM_BUFFER_SIZE).use { reader ->
            var index = 0L
            var current = reader.readLine()
            while (current != null) {
                val next = reader.readLine()
                val shouldContinue = onLine(index, current, next == null)
                if (!shouldContinue) return
                current = next
                index++
            }
        }
    }

    /**
     * Streams lines in reverse order from EOF to BOF using a fixed-size byte chunk buffer.
     * Splitting raw bytes on LF (`0x0A`) before UTF-8 decoding guarantees multi-byte UTF-8
     * sequences straddling chunk boundaries are never corrupted.
     */
    internal fun forEachLineReversed(
        file: File,
        chunkSize: Int = DEFAULT_REVERSE_READ_CHUNK_SIZE,
        onLine: (line: String, isLastLineInFile: Boolean) -> Unit,
    ) {
        require(chunkSize > 0) { "chunkSize must be positive: $chunkSize" }
        RandomAccessFile(file, "r").use { raf ->
            val fileLength = raf.length()
            if (fileLength == 0L) return

            raf.seek(fileLength - 1L)
            val fileEndsWithNewline = raf.read() == '\n'.code
            var position = if (fileEndsWithNewline) fileLength - 1L else fileLength

            val chunk = ByteArray(chunkSize)
            val lineBuffer = ReverseLineBuffer(maxRetainedCapacity = maxOf(chunkSize, DEFAULT_REVERSE_READ_CHUNK_SIZE))
            var isFirstEmitted = true
            var lineEndedWithNewline = fileEndsWithNewline

            while (position > 0L) {
                val toRead = minOf(chunkSize.toLong(), position).toInt()
                position -= toRead
                raf.seek(position)
                raf.readFully(chunk, 0, toRead)

                var segmentEnd = toRead
                for (i in toRead - 1 downTo 0) {
                    if (chunk[i] == '\n'.code.toByte()) {
                        val lineStart = i + 1
                        val line = if (lineBuffer.size == 0) {
                            var effectiveEnd = segmentEnd
                            if (lineEndedWithNewline && effectiveEnd > lineStart && chunk[effectiveEnd - 1] == '\r'.code.toByte()) {
                                effectiveEnd--
                            }
                            if (effectiveEnd == lineStart) {
                                ""
                            } else {
                                String(chunk, lineStart, effectiveEnd - lineStart, Charsets.UTF_8)
                            }
                        } else {
                            lineBuffer.appendReversedSlice(chunk, lineStart, segmentEnd)
                            lineBuffer.decodeAndReset(stripTrailingCr = lineEndedWithNewline)
                        }
                        onLine(line, isFirstEmitted)
                        isFirstEmitted = false
                        lineEndedWithNewline = true
                        segmentEnd = i
                    }
                }
                if (segmentEnd > 0) {
                    lineBuffer.appendReversedSlice(chunk, 0, segmentEnd)
                }
            }

            val firstLine = lineBuffer.decodeAndReset(stripTrailingCr = lineEndedWithNewline)
            onLine(firstLine, isFirstEmitted)
        }
    }

    /**
     * Reads only up to the HEADER record of the WAL using O(1) memory and I/O.
     * Useful for matching a candidate stage against a target before scanning the full journal.
     */
    fun readJournalHeader(journalFile: File): JournalHeader {
        var header: JournalHeader? = null
        forEachLineForward(journalFile) { index, raw, isLastLine ->
            val line = raw.trim()
            if (line.isEmpty()) return@forEachLineForward true
            val obj = try {
                JsonParser.parseString(line).asJsonObject
            } catch (e: Exception) {
                if (isLastLine) return@forEachLineForward false
                throw IllegalStateException("Corrupt journal line $index in $journalFile", e)
            }
            when (val type = obj.optionalString("type")) {
                "HEADER" -> {
                    val versionElement = obj.get("version")
                    if (versionElement != null && versionElement.isJsonPrimitive && versionElement.asJsonPrimitive.isNumber) {
                        val version = try {
                            versionElement.asInt
                        } catch (e: Exception) {
                            if (isLastLine) return@forEachLineForward false
                            throw IllegalStateException("Corrupt HEADER record at line $index in $journalFile", e)
                        }
                        require(version == JOURNAL_VERSION) { "Unsupported journal version: $version" }
                    }
                    header = try {
                        parseHeader(obj)
                    } catch (e: Exception) {
                        if (isLastLine) return@forEachLineForward false
                        throw IllegalStateException("Corrupt HEADER record at line $index in $journalFile", e)
                    }
                    return@forEachLineForward false
                }
                "DIR_META",
                "MOVE",
                JournalState.PUBLISHED.name,
                JournalState.COMMITTED.name,
                JournalState.ROLLED_BACK.name -> return@forEachLineForward true
                else -> {
                    if (isLastLine) return@forEachLineForward false
                    throw IllegalStateException("Unknown journal record type '$type' at line $index in $journalFile")
                }
            }
        }
        return requireNotNull(header) { "Missing HEADER in journal $journalFile" }
    }

    /**
     * Streams the entire WAL forward with O(1) memory, validating records and returning
     * the header, terminal state, and entry counts without retaining MOVE or DIR_META lists.
     */
    fun readJournalSummary(journalFile: File): JournalSummary {
        var header: JournalHeader? = null
        var state = JournalState.PUBLISHING
        var moveCount = 0L
        var directoryCount = 0L

        forEachLineForward(journalFile) { index, raw, isLastLine ->
            val line = raw.trim()
            if (line.isEmpty()) return@forEachLineForward true
            val obj = try {
                JsonParser.parseString(line).asJsonObject
            } catch (e: Exception) {
                // A truncated tail line means the process crashed before the WAL record was flushed
                // and therefore before the corresponding filesystem rename executed.
                if (isLastLine) return@forEachLineForward false
                throw IllegalStateException("Corrupt journal line $index in $journalFile", e)
            }
            when (val type = obj.optionalString("type")) {
                "HEADER" -> {
                    val versionElement = obj.get("version")
                    if (versionElement != null && versionElement.isJsonPrimitive && versionElement.asJsonPrimitive.isNumber) {
                        val version = try {
                            versionElement.asInt
                        } catch (e: Exception) {
                            if (isLastLine) return@forEachLineForward false
                            throw IllegalStateException("Corrupt HEADER record at line $index in $journalFile", e)
                        }
                        require(version == JOURNAL_VERSION) { "Unsupported journal version: $version" }
                    }
                    header = try {
                        parseHeader(obj)
                    } catch (e: Exception) {
                        if (isLastLine) return@forEachLineForward false
                        throw IllegalStateException("Corrupt HEADER record at line $index in $journalFile", e)
                    }
                }
                "DIR_META" -> {
                    try {
                        parseDirectoryMetadata(obj)
                    } catch (e: Exception) {
                        if (isLastLine) return@forEachLineForward false
                        throw IllegalStateException("Corrupt DIR_META record at line $index in $journalFile", e)
                    }
                    directoryCount++
                }
                "MOVE" -> {
                    try {
                        parseMoveRecord(obj)
                    } catch (e: Exception) {
                        if (isLastLine) return@forEachLineForward false
                        throw IllegalStateException("Corrupt MOVE record at line $index in $journalFile", e)
                    }
                    moveCount++
                }
                JournalState.PUBLISHED.name -> state = JournalState.PUBLISHED
                JournalState.COMMITTED.name -> state = JournalState.COMMITTED
                JournalState.ROLLED_BACK.name -> state = JournalState.ROLLED_BACK
                else -> {
                    if (isLastLine) return@forEachLineForward false
                    throw IllegalStateException("Unknown journal record type '$type' at line $index in $journalFile")
                }
            }
            true
        }

        val resolvedHeader = requireNotNull(header) { "Missing HEADER in journal $journalFile" }
        return JournalSummary(
            stage = resolvedHeader.stage,
            target = resolvedHeader.target,
            old = resolvedHeader.old,
            tree = resolvedHeader.tree,
            clean = resolvedHeader.clean,
            state = state,
            moveCount = moveCount,
            directoryCount = directoryCount,
        )
    }

    fun readJournal(journalFile: File): JournalSummary = readJournalSummary(journalFile)

    private fun isChildOfDir(candidate: Path, normalizedDir: Path): Boolean =
        candidate.startsWith(normalizedDir) && candidate != normalizedDir

    private fun isReplacementPair(
        evict: MoveRecord,
        install: MoveRecord,
        normalizedOld: Path,
    ): Boolean {
        val evictFrom = File(evict.from).toPath().normalize()
        val installTo = File(install.to).toPath().normalize()
        if (evictFrom != installTo) return false
        val evictTo = File(evict.to).toPath().normalize()
        if (!isChildOfDir(evictTo, normalizedOld)) return false
        val installFrom = File(install.from).toPath().normalize()
        return evictTo != installFrom && evictFrom != installFrom && evictTo != evictFrom
    }

    private fun rollbackReplacementPair(
        evict: MoveRecord,
        install: MoveRecord,
        old: File,
        exists: (File) -> Boolean,
        rename: (File, File) -> Unit,
    ) {
        val staged = File(install.from)
        val targetEntry = File(evict.from)
        val evicted = File(evict.to)
        val stagedExists = exists(staged)
        val targetExists = exists(targetEntry)
        val evictedExists = exists(evicted)
        when {
            stagedExists && targetExists && !evictedExists -> {
                // Already completely rolled back (or crash happened before evict rename).
            }
            stagedExists && !targetExists && evictedExists -> {
                // Install was already undone (or never ran); restore evicted original.
                try {
                    rename(evicted, targetEntry)
                } catch (rollback: Throwable) {
                    throw IllegalStateException("Rollback incomplete. Originals retained at $old", rollback)
                }
            }
            !stagedExists && targetExists && evictedExists -> {
                // Both evict and install ran; move replacement back to stage, then restore original.
                try {
                    rename(targetEntry, staged)
                    rename(evicted, targetEntry)
                } catch (rollback: Throwable) {
                    throw IllegalStateException("Rollback incomplete. Originals retained at $old", rollback)
                }
            }
            else -> {
                throw IllegalStateException(
                    "Rollback inconsistent for replacement pair: " +
                        "staged=$staged(exists=$stagedExists), " +
                        "target=$targetEntry(exists=$targetExists), " +
                        "evicted=$evicted(exists=$evictedExists). Originals retained at $old"
                )
            }
        }
    }

    private class ReverseMoveRollbackProcessor(
        private val old: File,
        private val exists: (File) -> Boolean,
        private val rename: (File, File) -> Unit,
    ) {
        private val normalizedOld = old.toPath().normalize()
        private var pendingMove: MoveRecord? = null

        fun onMoveReversed(move: MoveRecord) {
            val pending = pendingMove
            if (pending == null) {
                pendingMove = move
            } else if (isReplacementPair(evict = move, install = pending, normalizedOld = normalizedOld)) {
                rollbackReplacementPair(evict = move, install = pending, old = old, exists = exists, rename = rename)
                pendingMove = null
            } else {
                rollbackSingleMove(pending.from, pending.to, old, exists, rename)
                pendingMove = move
            }
        }

        fun finish() {
            val pending = pendingMove ?: return
            pendingMove = null
            rollbackSingleMove(pending.from, pending.to, old, exists, rename)
        }
    }

    private fun rollbackSingleMove(
        fromPath: String,
        toPath: String,
        old: File,
        exists: (File) -> Boolean,
        rename: (File, File) -> Unit,
    ) {
        val from = File(fromPath)
        val to = File(toPath)
        val fromExists = exists(from)
        val toExists = exists(to)
        when {
            toExists && !fromExists -> {
                try {
                    rename(to, from)
                } catch (rollback: Throwable) {
                    throw IllegalStateException("Rollback incomplete. Originals retained at $old", rollback)
                }
            }
            fromExists && !toExists -> {
                // Already undone or crash happened after WAL write and before rename.
            }
            !fromExists && !toExists -> {
                throw IllegalStateException("Rollback inconsistent: neither $from nor $to exists. Originals retained at $old")
            }
            else -> {
                throw IllegalStateException("Rollback inconsistent: both $from and $to exist. Originals retained at $old")
            }
        }
    }

    /**
     * Idempotently rolls back recorded moves in reverse order.
     * Safe to invoke after a crash at any point during publish() or a previous rollback().
     */
    fun rollbackMoves(
        moves: List<MoveRecord>,
        old: File,
        exists: (File) -> Boolean = ::defaultExists,
        rename: (File, File) -> Unit = { from, to -> check(from.renameTo(to)) { "Rename failed: $from" } },
    ) {
        val processor = ReverseMoveRollbackProcessor(old, exists, rename)
        for (i in moves.lastIndex downTo 0) {
            processor.onMoveReversed(moves[i])
        }
        processor.finish()
    }

    internal fun rollbackMovesFromJournal(
        journalFile: File,
        old: File,
        exists: (File) -> Boolean = ::defaultExists,
        rename: (File, File) -> Unit = { from, to -> check(from.renameTo(to)) { "Rename failed: $from" } },
        reverseChunkSize: Int = DEFAULT_REVERSE_READ_CHUNK_SIZE,
    ) {
        val processor = ReverseMoveRollbackProcessor(old, exists, rename)
        forEachLineReversed(journalFile, chunkSize = reverseChunkSize) { raw, isLastLineInFile ->
            val line = raw.trim()
            if (line.isEmpty()) return@forEachLineReversed
            val obj = try {
                JsonParser.parseString(line).asJsonObject
            } catch (e: Exception) {
                if (isLastLineInFile) return@forEachLineReversed
                throw IllegalStateException("Corrupt journal line in $journalFile", e)
            }
            if (obj.optionalString("type") == "MOVE") {
                val move = try {
                    parseMoveRecord(obj)
                } catch (e: Exception) {
                    if (isLastLineInFile) return@forEachLineReversed
                    throw IllegalStateException("Corrupt MOVE record in $journalFile", e)
                }
                processor.onMoveReversed(move)
            }
        }
        processor.finish()
    }

    internal fun streamJournalDirectoryMetadata(
        journalFile: File,
        expectedCount: Long = Long.MAX_VALUE,
        batchSize: Int = DIRECTORY_METADATA_BATCH_SIZE,
        onBatch: (List<DirectoryMetadata>) -> Unit,
    ) {
        require(batchSize > 0) { "batchSize must be positive: $batchSize" }
        if (expectedCount <= 0L) return
        val batch = ArrayList<DirectoryMetadata>(minOf(batchSize.toLong(), expectedCount).toInt())
        var emitted = 0L
        forEachLineForward(journalFile) { index, raw, isLastLine ->
            val line = raw.trim()
            if (line.isEmpty()) return@forEachLineForward true
            val obj = try {
                JsonParser.parseString(line).asJsonObject
            } catch (e: Exception) {
                if (isLastLine) return@forEachLineForward false
                throw IllegalStateException("Corrupt journal line $index in $journalFile", e)
            }
            if (obj.optionalString("type") == "DIR_META") {
                val meta = try {
                    parseDirectoryMetadata(obj)
                } catch (e: Exception) {
                    if (isLastLine) return@forEachLineForward false
                    throw IllegalStateException("Corrupt DIR_META record at line $index in $journalFile", e)
                }
                batch.add(meta)
                emitted++
                if (batch.size >= batchSize) {
                    onBatch(batch.toList())
                    batch.clear()
                }
                if (emitted >= expectedCount) return@forEachLineForward false
            }
            true
        }
        if (batch.isNotEmpty()) {
            onBatch(batch.toList())
            batch.clear()
        }
    }

    /**
     * Rolls back an unfinished journal on disk using bounded O(1) memory and marks it ROLLED_BACK.
     * Returns true if a rollback was performed, false if already COMMITTED or ROLLED_BACK.
     */
    fun rollbackFromJournal(
        journalFile: File,
        exists: (File) -> Boolean = ::defaultExists,
        rename: (File, File) -> Unit = { from, to -> check(from.renameTo(to)) { "Rename failed: $from" } },
        restoreDirectories: (List<DirectoryMetadata>) -> Unit = {},
        summary: JournalSummary? = null,
    ): Boolean = rollbackFromJournalInternal(
        journalFile = journalFile,
        summary = summary,
        exists = exists,
        rename = rename,
        restoreDirectories = restoreDirectories,
        reverseChunkSize = DEFAULT_REVERSE_READ_CHUNK_SIZE,
        directoryBatchSize = DIRECTORY_METADATA_BATCH_SIZE,
    )

    internal fun rollbackFromJournalInternal(
        journalFile: File,
        summary: JournalSummary? = null,
        exists: (File) -> Boolean = ::defaultExists,
        rename: (File, File) -> Unit = { from, to -> check(from.renameTo(to)) { "Rename failed: $from" } },
        restoreDirectories: (List<DirectoryMetadata>) -> Unit = {},
        reverseChunkSize: Int = DEFAULT_REVERSE_READ_CHUNK_SIZE,
        directoryBatchSize: Int = DIRECTORY_METADATA_BATCH_SIZE,
    ): Boolean {
        val resolved = summary ?: readJournalSummary(journalFile)
        if (resolved.state == JournalState.COMMITTED || resolved.state == JournalState.ROLLED_BACK) {
            return false
        }
        if (resolved.moveCount > 0L) {
            rollbackMovesFromJournal(
                journalFile = journalFile,
                old = File(resolved.old),
                exists = exists,
                rename = rename,
                reverseChunkSize = reverseChunkSize,
            )
        }
        if (resolved.directoryCount > 0L) {
            streamJournalDirectoryMetadata(
                journalFile = journalFile,
                expectedCount = resolved.directoryCount,
                batchSize = directoryBatchSize,
                onBatch = restoreDirectories,
            )
        }
        appendJournalState(journalFile, JournalState.ROLLED_BACK)
        return true
    }

    fun publish(
        tree: File, target: File, old: File, clean: Boolean, protectedNames: Set<String>,
        isDirectory: (File) -> Boolean,
        exists: (File) -> Boolean = ::defaultExists,
        journalFile: File? = null,
        previousDirectories: List<DirectoryMetadata> = emptyList(),
        rename: (File, File) -> Unit = { from, to -> check(from.renameTo(to)) { "Rename failed: $from" } },
    ): Pending {
        val undoMutable: MutableList<Pair<File, File>>? = if (journalFile == null) mutableListOf() else null
        val undo: List<Pair<File, File>> = undoMutable ?: emptyList()
        var moveCount = 0L
        val journal = journalFile?.let { file ->
            val writer = JournalWriter(file)
            try {
                writer.writeHeader(
                    stage = old.parentFile ?: file.parentFile ?: old,
                    target = target,
                    old = old,
                    tree = tree,
                    clean = clean,
                )
                previousDirectories.forEach { writer.writeDirectoryMetadata(it) }
                writer
            } catch (failure: Throwable) {
                runCatching { writer.close() }
                throw failure
            }
        }
        fun move(from: File, to: File) {
            // Write-ahead log: record the move BEFORE executing the rename.
            journal?.writeMove(from, to)
            rename(from, to)
            undoMutable?.add(to to from)
            moveCount++
        }
        fun merge(source: File, destination: File) {
            val before = checkNotNull(destination.listFiles()) { "Cannot list snapshot install destination: path=$destination" }.associateBy { it.name }
            val after = checkNotNull(source.listFiles()) { "Cannot list snapshot install source: path=$source" }.associateBy { it.name }
            if (destination == target) require(after.keys.none { it in protectedNames }) {
                "Snapshot contains protected root entries: path=$source actual=${after.keys.intersect(protectedNames)}"
            }
            for ((name, existing) in before) {
                if (destination == target && name in protectedNames) continue
                val replacement = after[name]
                if (replacement == null && !clean) continue
                if (!clean && replacement != null && isDirectory(existing) && isDirectory(replacement)) {
                    merge(replacement, existing)
                } else {
                    move(existing, File(old, moveCount.toString()))
                    if (replacement != null) move(replacement, existing)
                }
            }
            after.filterKeys { it !in before }.forEach { (name, file) -> move(file, File(destination, name)) }
        }
        val pending = Pending(undo, rename, old, exists, journalFile)
        try {
            merge(tree, target)
            journal?.writeState(JournalState.PUBLISHED)
            journal?.close()
            return pending
        } catch (failure: Throwable) {
            runCatching { journal?.close() }
            pending.rollback()
            runCatching { pending.markRolledBack() }
            throw failure
        }
    }
}
