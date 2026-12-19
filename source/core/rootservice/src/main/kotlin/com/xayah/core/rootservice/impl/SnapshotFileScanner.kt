package com.xayah.core.rootservice.impl

import android.os.Build
import android.system.StructStat
import android.system.Os
import com.xayah.core.util.SnapshotHashIndex
import android.system.OsConstants
import com.xayah.core.rootservice.parcelables.SnapshotEntryParcelable
import com.xayah.core.util.FileSnapshotChainUtil
import java.io.File
import java.io.IOException
import java.security.MessageDigest

/** Per-scan buffer, shared by files in a serial traversal. */
internal class SnapshotFileScanner(private val previous: SnapshotHashIndex = SnapshotHashIndex.EMPTY) {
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

    fun scan(
        path: String,
        prunedRelativeDirs: List<String> = emptyList(),
        excludedPatterns: List<String> = emptyList(),
    ): List<SnapshotEntryParcelable> {
        hashedBytes = 0L
        reusedFiles = 0
        skippedSpecialFiles = 0
        specialExamples.clear()
        if (path.isBlank()) throw IOException("Empty scan root")
        val root = File(path)
        val rootStat = Os.lstat(root.absolutePath)
        if (!OsConstants.S_ISDIR(rootStat.st_mode)) {
            throw IOException("Scan root is not a directory: ${root.absolutePath}")
        }
        val pruned = prunedRelativeDirs.mapNotNull(::normalizeRelativeFilter).toSet()
        val globs = excludedPatterns.mapNotNull(::compileSnapshotGlob)
        val result = mutableListOf<SnapshotEntryParcelable>()
        scanDirectoryStrict(root, prefix = "", result = result, prunedRelativeDirs = pruned, excludedGlobs = globs)
        return result.sortedBy { it.path }
    }

    private fun scanDirectoryStrict(
        dir: File,
        prefix: String,
        result: MutableList<SnapshotEntryParcelable>,
        prunedRelativeDirs: Set<String>,
        excludedGlobs: List<CompiledGlob>,
    ) {
        val children = dir.listFiles() ?: throw IOException("Failed to list directory: ${dir.absolutePath}")
        children.sortedBy { it.name }.forEach { child ->
            val relative = if (prefix.isEmpty()) child.name else "$prefix/${child.name}"
            if (!FileSnapshotChainUtil.isSafeRelativePath(relative)) {
                throw IOException("Unsupported file name for snapshot: ${child.absolutePath}")
            }
            val absPath = child.absolutePath
            val stat = Os.lstat(absPath)
            val isDirectory = OsConstants.S_ISDIR(stat.st_mode)
            if (isPrunedDirectory(relative, prunedRelativeDirs)) return@forEach
            if (isExcludedByGlob(relative, child.name, excludedGlobs)) return@forEach
            val mode = stat.st_mode and 0xFFF
            when {
                OsConstants.S_ISLNK(stat.st_mode) -> {
                    val target = Os.readlink(absPath) ?: throw IOException("readlink returned null: $absPath")
                    result += SnapshotEntryParcelable(
                        path = relative,
                        type = SnapshotEntryParcelable.TYPE_SYMLINK,
                        size = stat.st_size,
                        mtime = stat.st_mtime,
                        mode = mode,
                        uid = stat.st_uid,
                        gid = stat.st_gid,
                        symlinkTarget = target,
                        dev = stat.st_dev,
                        inode = stat.st_ino,
                    )
                }

                isDirectory -> {
                    result += SnapshotEntryParcelable(
                        path = relative,
                        type = SnapshotEntryParcelable.TYPE_DIR,
                        size = stat.st_size,
                        mtime = stat.st_mtime,
                        mode = mode,
                        uid = stat.st_uid,
                        gid = stat.st_gid,
                        dev = stat.st_dev,
                        inode = stat.st_ino,
                    )
                    scanDirectoryStrict(
                        dir = child,
                        prefix = relative,
                        result = result,
                        prunedRelativeDirs = prunedRelativeDirs,
                        excludedGlobs = excludedGlobs,
                    )
                }

                OsConstants.S_ISREG(stat.st_mode) -> {
                    val nanos = nanos(stat)
                    val saved = previous.lookup(relative, stat.st_size, stat.st_mtime, stat.st_dev, stat.st_ino, nanos)
                    if (saved != null) reusedFiles++
                    val sha256 = saved ?: sha256FileStrict(
                        expectedNanos = nanos,
                        file = child,
                        expectedSize = stat.st_size,
                        expectedMtime = stat.st_mtime,
                        expectedDev = stat.st_dev,
                        expectedInode = stat.st_ino,
                    )
                    result += SnapshotEntryParcelable(
                        path = relative,
                        type = SnapshotEntryParcelable.TYPE_FILE,
                        size = stat.st_size,
                        mtime = stat.st_mtime,
                        mode = mode,
                        uid = stat.st_uid,
                        gid = stat.st_gid,
                        contentSha256 = sha256,
                        mtimeNanos = nanos,
                        dev = stat.st_dev,
                        inode = stat.st_ino,
                    )
                }

                // FIFOs, sockets and device nodes are runtime resources, not restorable app data.
                // Never open them (which could block or access a device) or fail the whole snapshot.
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
                }
            }
        }
    }

    /**
     * 流式计算普通文件 SHA-256，并验证读取期间文件身份、大小和 mtime 未变化。
     * 使用 O_NOFOLLOW 打开，避免扫描与打开之间被替换为符号链接；异常一律向上抛出，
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
        val fd = Os.open(path, OsConstants.O_RDONLY or OsConstants.O_NOFOLLOW, 0)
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
            val digest = MessageDigest.getInstance("SHA-256")
            val buffer = scanBuffer
            var total = 0L
            while (true) {
                val read = Os.read(fd, buffer, 0, buffer.size)
                if (read == 0) break
                digest.update(buffer, 0, read)
                total += read
                hashedBytes += read
            }
            val after = Os.fstat(fd)
            if (total != expectedSize ||
                after.st_size != expectedSize ||
                after.st_mtime != expectedMtime || nanos(after) != expectedNanos ||
                after.st_dev != expectedDev ||
                after.st_ino != expectedInode
            ) {
                throw IOException("File changed during content scan: $path")
            }
            val bytes = digest.digest()
            val hex = StringBuilder(bytes.size * 2)
            bytes.forEach { b ->
                val value = b.toInt() and 0xFF
                hex.append(HEX_DIGITS[value ushr 4])
                hex.append(HEX_DIGITS[value and 0x0F])
            }
            return hex.toString()
        } finally {
            Os.close(fd)
        }
    }
}
