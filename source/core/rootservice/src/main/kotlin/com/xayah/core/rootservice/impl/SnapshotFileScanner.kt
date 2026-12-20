package com.xayah.core.rootservice.impl

import android.os.Build
import android.system.StructStat
import android.system.Os
import com.xayah.core.util.SnapshotHashIndex
import com.xayah.core.util.SnapshotHashLookup
import android.system.OsConstants
import com.xayah.core.rootservice.parcelables.SnapshotEntryParcelable
import com.xayah.core.util.FileSnapshotChainUtil
import java.io.File
import java.io.IOException
import java.io.RandomAccessFile
import java.nio.file.Files
import java.nio.charset.CodingErrorAction
import java.security.MessageDigest

/** Per-scan buffer, shared by files in a serial traversal. */
internal class SnapshotFileScanner(
    private val previous: SnapshotHashLookup = SnapshotHashIndex.EMPTY,
    private val workDirectory: File = File(System.getProperty("java.io.tmpdir") ?: "/data/local/tmp"),
    private val onProgress: (Progress) -> Unit = {},
) {
    data class Progress(val phase: String, val lastPath: String, val visitedEntries: Long,
        val emittedEntries: Long, val hashedBytes: Long, val reusedFiles: Int, val skippedSpecialFiles: Int)
    var visitedEntries = 0L
        private set
    var emittedEntries = 0L
        private set
    private var phase = "idle"
    private var lastPath = ""
    private var nextProgressNanos = 0L
    private fun progress(force: Boolean = false) {
        val now = System.nanoTime()
        if (force || now >= nextProgressNanos) {
            nextProgressNanos = now + 1_000_000_000L
            onProgress(Progress(phase, lastPath, visitedEntries, emittedEntries, hashedBytes, reusedFiles, skippedSpecialFiles))
        }
    }

    var hashedBytes = 0L
        private set
    var reusedFiles = 0
        private set
    var skippedSpecialFiles = 0
        private set
    private val specialExamples = mutableListOf<String>()
    val skippedSpecialExamples: List<String>
        get() = specialExamples.toList()

    private fun nanos(stat: StructStat) = if (Build.VERSION.SDK_INT >= 27) stat.st_mtim.tv_nsec else -1L
    private val scanBuffer = ByteArray(64 * 1024)
    private val HEX_DIGITS = "0123456789abcdef".toCharArray()

    private data class CompiledGlob(
        val regex: Regex,
        val basenameOnly: Boolean,
    )

    private fun normalizeRelativeFilter(path: String): String? {
        val normalized = path.replace('\\', '/').trim().trim('/')
        if (normalized.isEmpty()) return null
        val parts = normalized.split('/').filter { it.isNotEmpty() && it != "." }
        if (parts.isEmpty() || parts.any { it == ".." }) return null
        return parts.joinToString("/")
    }

    private fun compileSnapshotGlob(pattern: String): CompiledGlob? {
        val normalized = normalizeRelativeFilter(pattern) ?: return null
        val body = StringBuilder()
        var index = 0
        while (index < normalized.length) {
            val c = normalized[index]
            when (c) {
                '*' -> {
                    while (index + 1 < normalized.length && normalized[index + 1] == '*') index++
                    body.append(".*")
                }
                '?' -> body.append('.')
                '[' -> {
                    val close = normalized.indexOf(']', index + 1)
                    if (close < 0) {
                        body.append("\\[")
                    } else {
                        val content = normalized.substring(index + 1, close)
                        if (content.isEmpty()) {
                            body.append("\\[\\]")
                        } else {
                            body.append('[')
                            var i = 0
                            if (content[0] == '!' || content[0] == '^') {
                                body.append('^')
                                i = 1
                            }
                            while (i < content.length) {
                                when (val ch = content[i]) {
                                    '\\' -> body.append("\\\\")
                                    ']' -> body.append("\\]")
                                    '[' -> body.append("\\[")
                                    '^' -> if (i == 0) body.append("\\^") else body.append('^')
                                    else -> body.append(ch)
                                }
                                i++
                            }
                            body.append(']')
                        }
                        index = close
                    }
                }
                else -> {
                    if (c in "\\.^$|(){}+") body.append('\\')
                    body.append(c)
                }
            }
            index++
        }
        val basenameOnly = '/' !in normalized
        return CompiledGlob(Regex("^$body$"), basenameOnly)
    }

    private fun isPrunedDirectory(relative: String, prunedRelativeDirs: Set<String>): Boolean =
        prunedRelativeDirs.any { dir -> relative == dir || relative.startsWith("$dir/") }

    private fun isExcludedByGlob(relative: String, basename: String, globs: List<CompiledGlob>): Boolean =
        globs.any { glob ->
            glob.regex.matches(relative) || (glob.basenameOnly && glob.regex.matches(basename))
        }

    /** Compatibility collector for small callers; the production Root endpoint uses scanTo. */
    fun scan(path: String, prunedRelativeDirs: List<String> = emptyList(),
        excludedPatterns: List<String> = emptyList()): List<SnapshotEntryParcelable> {
        val result = mutableListOf<SnapshotEntryParcelable>()
        scanTo(path, prunedRelativeDirs, excludedPatterns) { result += it }
        return result.sortedBy { it.path }
    }

    /** One directory iterator and one entry at a time; the pending-directory queue is on disk. */
    fun scanTo(path: String, prunedRelativeDirs: List<String> = emptyList(),
        excludedPatterns: List<String> = emptyList(), emit: (SnapshotEntryParcelable) -> Unit) {
        hashedBytes = 0L
        reusedFiles = 0
        skippedSpecialFiles = 0
        visitedEntries = 0L
        emittedEntries = 0L
        phase = "begin"
        lastPath = ""
        nextProgressNanos = 0L
        specialExamples.clear()
        if (path.isBlank()) throw IOException("Empty scan root")
        val root = File(path).absoluteFile
        val rootStat = Os.lstat(root.path)
        if (!OsConstants.S_ISDIR(rootStat.st_mode)) throw IOException("Scan root is not a directory: ${root.path}")
        val pruned = prunedRelativeDirs.mapNotNull(::normalizeRelativeFilter).toSet()
        val globs = excludedPatterns.mapNotNull(::compileSnapshotGlob)
        DirectoryQueue(workDirectory).use { queue ->
            queue.add("")
            while (true) {
                val prefix = queue.next() ?: break
                val dir = if (prefix.isEmpty()) root else File(root, prefix)
                val currentRoot = Os.lstat(root.path)
                if (!OsConstants.S_ISDIR(currentRoot.st_mode) || currentRoot.st_dev != rootStat.st_dev || currentRoot.st_ino != rootStat.st_ino) {
                    throw IOException("Scan root replaced: path=${root.path}")
                }
                var parent = root
                for (component in prefix.split('/').filter { it.isNotEmpty() }) {
                    parent = File(parent, component)
                    if (!OsConstants.S_ISDIR(Os.lstat(parent.path).st_mode)) {
                        throw IOException("Scan directory parent became a symlink/non-directory: path=${parent.path}")
                    }
                }
                phase = "list-directory"
                lastPath = prefix
                progress()
                val before = Os.lstat(dir.path)
                if (!OsConstants.S_ISDIR(before.st_mode)) throw IOException("Directory changed before scan: path=${dir.path}")
                children(dir) { child ->
                    val relative = if (prefix.isEmpty()) child.name else "$prefix/${child.name}"
                    lastPath = relative
                    phase = "stat-entry"
                    visitedEntries++
                    progress()
                    if (!FileSnapshotChainUtil.isSafeRelativePath(relative)) {
                        throw IOException("Unsupported file name for snapshot: ${child.absolutePath}")
                    }
                    val stat = Os.lstat(child.absolutePath)
                    if (isPrunedDirectory(relative, pruned) || isExcludedByGlob(relative, child.name, globs)) return@children
                    val mode = stat.st_mode and 0xFFF
                    val entry = when {
                        OsConstants.S_ISLNK(stat.st_mode) -> SnapshotEntryParcelable(relative,
                            SnapshotEntryParcelable.TYPE_SYMLINK, stat.st_size, stat.st_mtime, mode,
                            stat.st_uid, stat.st_gid, Os.readlink(child.path)
                                ?: throw IOException("readlink returned null: ${child.path}"),
                            dev = stat.st_dev, inode = stat.st_ino)
                        OsConstants.S_ISDIR(stat.st_mode) -> {
                            queue.add(relative)
                            SnapshotEntryParcelable(relative, SnapshotEntryParcelable.TYPE_DIR,
                                stat.st_size, stat.st_mtime, mode, stat.st_uid, stat.st_gid,
                                dev = stat.st_dev, inode = stat.st_ino)
                        }
                        OsConstants.S_ISREG(stat.st_mode) -> {
                            val nanos = nanos(stat)
                            val saved = previous.lookup(relative, stat.st_size, stat.st_mtime, stat.st_dev, stat.st_ino, nanos)
                            if (saved != null) reusedFiles++
                            phase = "hash-file"
                            val sha256 = saved ?: sha256FileStrict(child, nanos, stat.st_size,
                                stat.st_mtime, stat.st_dev, stat.st_ino)
                            SnapshotEntryParcelable(relative, SnapshotEntryParcelable.TYPE_FILE,
                                stat.st_size, stat.st_mtime, mode, stat.st_uid, stat.st_gid,
                                contentSha256 = sha256, dev = stat.st_dev, inode = stat.st_ino, mtimeNanos = nanos)
                        }
                        else -> {
                            skippedSpecialFiles++
                            if (specialExamples.size < 5) {
                                val type = when {
                                    OsConstants.S_ISFIFO(stat.st_mode) -> "FIFO"
                                    OsConstants.S_ISSOCK(stat.st_mode) -> "SOCKET"
                                    OsConstants.S_ISCHR(stat.st_mode) -> "CHAR_DEVICE"
                                    OsConstants.S_ISBLK(stat.st_mode) -> "BLOCK_DEVICE"
                                    else -> "SPECIAL"
                                }
                                specialExamples += "path=${relative.take(256)} type=$type mode=${stat.st_mode}"
                            }
                            null
                        }
                    }
                    if (entry != null) {
                        phase = "write-entry"
                        emit(entry)
                        emittedEntries++
                    }
                }
                val after = Os.lstat(dir.path)
                if (!OsConstants.S_ISDIR(after.st_mode) || after.st_dev != before.st_dev || after.st_ino != before.st_ino) {
                    throw IOException("Directory replaced during scan: path=${dir.path}")
                }
            }
        }
        phase = "scan-complete"
        progress(force = true)
    }

    private fun children(dir: File, consume: (File) -> Unit) {
        if (Build.VERSION.SDK_INT >= 26) {
            Files.newDirectoryStream(dir.toPath()).use { stream -> stream.forEach { consume(it.toFile()) } }
            return
        }
        // API 24/25 has no java.nio.file directory stream. Toybox find writes NUL names;
        // consume its pipe without keeping a directory-sized array or interpreting a shell.
        val errors = File.createTempFile("databackup-scan-find-", ".tmp", workDirectory)
        val process = ProcessBuilder("/system/bin/find", dir.path, "-mindepth", "1", "-maxdepth", "1", "-print0")
            .redirectError(errors).start()
        try {
            process.inputStream.buffered(64 * 1024).use { input ->
                val bytes = java.io.ByteArrayOutputStream(256)
                while (true) {
                    val byte = input.read()
                    if (byte < 0) {
                        if (bytes.size() != 0) throw IOException("Truncated directory name: ${dir.path}")
                        break
                    }
                    if (byte == 0) {
                        val decoder = Charsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                            .onUnmappableCharacter(CodingErrorAction.REPORT)
                        consume(File(decoder.decode(java.nio.ByteBuffer.wrap(bytes.toByteArray())).toString()))
                        bytes.reset()
                    } else {
                        if (bytes.size() >= 16 * 1024) throw IOException("Directory name exceeds scan limit: ${dir.path}")
                        bytes.write(byte)
                    }
                }
            }
            val exit = process.waitFor()
            if (exit != 0) throw IOException("Directory listing failed: path=${dir.path} exit=$exit error=" +
                errors.inputStream().use { val bytes = ByteArray(2048); val read = it.read(bytes); if (read <= 0) "" else String(bytes, 0, read, Charsets.UTF_8) })
        } finally {
            process.destroy()
            errors.delete()
        }
    }

    /** Unlinked random-access queue: no backlog or directory depth is retained on the heap. */
    private class DirectoryQueue(workDirectory: File) : java.io.Closeable {
        private val file = File.createTempFile("databackup-scan-dirs-", ".tmp", workDirectory)
        private val data = RandomAccessFile(file, "rw")
        private var readOffset = 0L
        private var writeOffset = 0L
        init {
            if (!file.delete()) {
                data.close()
                throw IOException("Cannot unlink scan directory queue: $file")
            }
        }
        fun add(relative: String) {
            val bytes = relative.toByteArray(Charsets.UTF_8)
            require(bytes.size <= 16 * 1024) { "Scan directory path is too long: $relative" }
            data.seek(writeOffset)
            data.writeInt(bytes.size)
            data.write(bytes)
            writeOffset = data.filePointer
        }
        fun next(): String? {
            if (readOffset == writeOffset) return null
            data.seek(readOffset)
            val bytes = ByteArray(data.readInt())
            data.readFully(bytes)
            readOffset = data.filePointer
            return bytes.toString(Charsets.UTF_8)
        }
        override fun close() { data.close(); file.delete() }
    }

    /**
     * 流式计算普通文件 SHA-256，并验证读取期间文件身份、大小和 mtime 未变化。
     * 使用 O_NOFOLLOW | O_NONBLOCK 打开，避免扫描与打开之间被替换为符号链接或 FIFO 导致永久阻塞；
     * 读取循环严格限制上限为 expectedSize + 1，防止并发增长文件被无限读取；异常一律向上抛出，
     * 由整次严格扫描标记失败，绝不生成不完整的内容指纹。
     */
    private fun sha256FileStrict(
        file: File,
        expectedNanos: Long,
        expectedSize: Long,
        expectedMtime: Long,
        expectedDev: Long,
        expectedInode: Long,
    ): String {
        val path = file.absolutePath
        val fd = Os.open(
            path,
            OsConstants.O_RDONLY or OsConstants.O_NOFOLLOW or OsConstants.O_NONBLOCK,
            0,
        )
        try {
            val opened = Os.fstat(fd)
            if (!OsConstants.S_ISREG(opened.st_mode) ||
                opened.st_size != expectedSize ||
                opened.st_mtime != expectedMtime || nanos(opened) != expectedNanos ||
                opened.st_dev != expectedDev ||
                opened.st_ino != expectedInode
            ) {
                throw IOException("File changed before content scan: $path")
            }
            val hex = hashBounded(
                path = path,
                expectedSize = expectedSize,
                buffer = scanBuffer,
                readChunk = { buf, len -> Os.read(fd, buf, 0, len) },
                onBytesRead = { count ->
                    hashedBytes += count
                    progress()
                },
            )
            val after = Os.fstat(fd)
            if (after.st_size != expectedSize ||
                after.st_mtime != expectedMtime || nanos(after) != expectedNanos ||
                after.st_dev != expectedDev ||
                after.st_ino != expectedInode
            ) {
                throw IOException("File changed during content scan: $path")
            }
            return hex
        } finally {
            Os.close(fd)
        }
    }

    internal companion object {
        private val HEX = "0123456789abcdef".toCharArray()

        internal fun hashBounded(
            path: String,
            expectedSize: Long,
            buffer: ByteArray,
            readChunk: (ByteArray, Int) -> Int,
            onBytesRead: (Int) -> Unit = {},
        ): String {
            require(expectedSize >= 0L) { "Negative expectedSize=$expectedSize for $path" }
            val digest = MessageDigest.getInstance("SHA-256")
            var total = 0L
            while (true) {
                val remainingPlusOne = (expectedSize - total) + 1L
                val toRead = minOf(buffer.size.toLong(), remainingPlusOne).toInt()
                val read = readChunk(buffer, toRead)
                if (read <= 0) break
                total += read
                if (total > expectedSize) {
                    throw IOException("File grew during content scan: $path expected=$expectedSize read>=$total")
                }
                digest.update(buffer, 0, read)
                onBytesRead(read)
            }
            if (total != expectedSize) {
                throw IOException("File truncated during content scan: $path expected=$expectedSize actual=$total")
            }
            val bytes = digest.digest()
            val hex = StringBuilder(bytes.size * 2)
            bytes.forEach { b ->
                val value = b.toInt() and 0xFF
                hex.append(HEX[value ushr 4])
                hex.append(HEX[value and 0x0F])
            }
            return hex.toString()
        }
    }
}
