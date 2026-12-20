package com.xayah.core.util

import com.google.gson.Gson
import com.google.gson.JsonObject
import com.google.gson.JsonParser
import java.io.BufferedWriter
import java.io.File
import java.io.FileOutputStream
import java.io.OutputStreamWriter
import java.nio.file.Files
import java.nio.file.LinkOption

/** Publish a checked tree on the same filesystem, retaining Android's package directory inode. */
object SnapshotInstaller {
    const val JOURNAL_FILE_NAME = "install-journal.jsonl"
    private const val JOURNAL_VERSION = 1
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

    data class JournalData(
        val stage: String,
        val target: String,
        val old: String,
        val tree: String,
        val clean: Boolean,
        val state: JournalState,
        val moves: List<MoveRecord>,
        val previousDirectories: List<DirectoryMetadata>,
    )

    internal class JournalWriter(private val file: File) : AutoCloseable {
        init {
            trimIncompleteTail(file)
        }
        private val stream = FileOutputStream(file, true)
        private val writer = BufferedWriter(OutputStreamWriter(stream, Charsets.UTF_8))

        private fun trimIncompleteTail(target: File) {
            if (!target.exists() || target.length() == 0L) return
            java.io.RandomAccessFile(target, "rw").use { raf ->
                val len = raf.length()
                raf.seek(len - 1)
                if (raf.read() == '\n'.code) return
                var pos = len - 1
                while (pos > 0) {
                    pos--
                    raf.seek(pos)
                    if (raf.read() == '\n'.code) {
                        raf.setLength(pos + 1)
                        raf.fd.sync()
                        return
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
        fun rollback() {
            rollbackMoves(undo.map { MoveRecord(it.second.path, it.first.path) }, old, exists, rename)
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

    fun readJournal(journalFile: File): JournalData {
        val lines = journalFile.readLines(Charsets.UTF_8)
        var stage: String? = null
        var target: String? = null
        var old: String? = null
        var tree: String? = null
        var clean = false
        var state = JournalState.PUBLISHING
        val moves = mutableListOf<MoveRecord>()
        val previousDirectories = mutableListOf<DirectoryMetadata>()

        lines.forEachIndexed { index, raw ->
            val line = raw.trim()
            if (line.isEmpty()) return@forEachIndexed
            val obj = try {
                JsonParser.parseString(line).asJsonObject
            } catch (e: Exception) {
                // A truncated tail line means the process crashed before the WAL record was flushed
                // and therefore before the corresponding filesystem rename executed.
                if (index == lines.lastIndex) return@forEachIndexed
                throw IllegalStateException("Corrupt journal line $index in $journalFile", e)
            }
            when (val type = obj.get("type")?.asString) {
                "HEADER" -> {
                    val version = obj.get("version")?.asInt
                    require(version == JOURNAL_VERSION) { "Unsupported journal version: $version" }
                    stage = obj.get("stage").asString
                    target = obj.get("target").asString
                    old = obj.get("old").asString
                    tree = obj.get("tree").asString
                    clean = obj.get("clean").asBoolean
                }
                "DIR_META" -> {
                    previousDirectories.add(
                        DirectoryMetadata(
                            path = obj.get("path").asString,
                            size = obj.get("size").asLong,
                            mtime = obj.get("mtime").asLong,
                            mode = obj.get("mode").asInt,
                            uid = obj.get("uid").asInt,
                            gid = obj.get("gid").asInt,
                        )
                    )
                }
                "MOVE" -> {
                    moves.add(MoveRecord(from = obj.get("from").asString, to = obj.get("to").asString))
                }
                JournalState.PUBLISHED.name -> state = JournalState.PUBLISHED
                JournalState.COMMITTED.name -> state = JournalState.COMMITTED
                JournalState.ROLLED_BACK.name -> state = JournalState.ROLLED_BACK
                else -> {
                    if (index == lines.lastIndex) return@forEachIndexed
                    throw IllegalStateException("Unknown journal record type '$type' at line $index in $journalFile")
                }
            }
        }
        return JournalData(
            stage = requireNotNull(stage) { "Missing HEADER in journal $journalFile" },
            target = requireNotNull(target) { "Missing target in journal $journalFile" },
            old = requireNotNull(old) { "Missing old in journal $journalFile" },
            tree = requireNotNull(tree) { "Missing tree in journal $journalFile" },
            clean = clean,
            state = state,
            moves = moves,
            previousDirectories = previousDirectories,
        )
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
        for (move in moves.asReversed()) {
            val from = File(move.from)
            val to = File(move.to)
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
    }

    /**
     * Rolls back an unfinished journal on disk and marks it ROLLED_BACK.
     * Returns true if a rollback was performed, false if already COMMITTED or ROLLED_BACK.
     */
    fun rollbackFromJournal(
        journalFile: File,
        exists: (File) -> Boolean = ::defaultExists,
        rename: (File, File) -> Unit = { from, to -> check(from.renameTo(to)) { "Rename failed: $from" } },
        restoreDirectories: (List<DirectoryMetadata>) -> Unit = {},
    ): Boolean {
        val data = readJournal(journalFile)
        if (data.state == JournalState.COMMITTED || data.state == JournalState.ROLLED_BACK) {
            return false
        }
        rollbackMoves(data.moves, File(data.old), exists, rename)
        if (data.previousDirectories.isNotEmpty()) {
            restoreDirectories(data.previousDirectories)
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
        val undo = mutableListOf<Pair<File, File>>()
        val journal = journalFile?.let { file ->
            JournalWriter(file).also { writer ->
                writer.writeHeader(
                    stage = old.parentFile ?: file.parentFile ?: old,
                    target = target,
                    old = old,
                    tree = tree,
                    clean = clean,
                )
                previousDirectories.forEach { writer.writeDirectoryMetadata(it) }
            }
        }
        fun move(from: File, to: File) {
            // Write-ahead log: record the move BEFORE executing the rename.
            journal?.writeMove(from, to)
            rename(from, to)
            undo.add(to to from)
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
                    move(existing, File(old, undo.size.toString()))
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
