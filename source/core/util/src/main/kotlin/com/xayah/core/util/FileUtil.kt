package com.xayah.core.util

import android.system.Os
import android.system.OsConstants
import java.io.File
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Paths

object FileUtil {
    private data class EntryStat(
        val dev: Long,
        val ino: Long,
        val nlink: Long,
        val blocksBytes: Long,
        val isDirectory: Boolean,
        val isSymlink: Boolean,
    )

    fun listFilePaths(path: String, listFiles: Boolean = true, listDirs: Boolean = true): List<String> = runCatching {
        File(path).listFiles()!!.filter { (it.isFile && listFiles) || (it.isDirectory && listDirs) }.map { it.path }
    }.getOrElse { listOf() }

    /**
     * 按实际磁盘占用（st_blocks * 512）统计文件或目录大小，与 native 侧 calculateSize 及 du 语义一致：
     * - 稀疏文件按已分配块数计入，避免逻辑大小虚高；
     * - 硬链接按 (st_dev, st_ino) 去重；
     * - 目录本身按其已分配块数计入；
     * - 根路径为指向目录的软链接时解引用进入目标目录，目录树内部软链接不跟随。
     */
    fun calculateSize(path: String): Long {
        if (path.isEmpty()) return 0L
        val rootStat = statEntry(path, followSymlink = false) ?: return 0L
        val walkRoot = if (rootStat.isSymlink) {
            val targetStat = statEntry(path, followSymlink = true)
            if (targetStat != null && targetStat.isDirectory) {
                runCatching { File(path).canonicalFile }.getOrElse { File(path) }
            } else {
                return rootStat.blocksBytes
            }
        } else {
            File(path)
        }

        var totalBytes = 0L
        val seenInodes = HashSet<Pair<Long, Long>>()
        val queue = ArrayDeque<File>()
        queue.add(walkRoot)

        while (queue.isNotEmpty()) {
            val current = queue.removeFirst()
            val st = statEntry(current.path, followSymlink = false) ?: continue
            if (!st.isDirectory && st.nlink > 1L) {
                if (!seenInodes.add(st.dev to st.ino)) {
                    continue
                }
            }
            totalBytes += st.blocksBytes
            if (st.isDirectory && !st.isSymlink) {
                val children = runCatching { current.listFiles() }.getOrNull() ?: continue
                for (child in children) {
                    queue.add(child)
                }
            }
        }
        return totalBytes
    }

    private fun statEntry(path: String, followSymlink: Boolean): EntryStat? {
        // 优先使用 Android Os.lstat / Os.stat（覆盖 API 21+）
        try {
            val st = if (followSymlink) Os.stat(path) else Os.lstat(path)
            val blocksBytes = if (st.st_blocks > 0L) st.st_blocks * 512L else 0L
            return EntryStat(
                dev = st.st_dev,
                ino = st.st_ino,
                nlink = st.st_nlink,
                blocksBytes = blocksBytes,
                isDirectory = OsConstants.S_ISDIR(st.st_mode),
                isSymlink = OsConstants.S_ISLNK(st.st_mode),
            )
        } catch (_: android.system.ErrnoException) {
            return null
        } catch (_: Throwable) {
            // 非 Android JVM 环境（如单元测试）进入下方回退逻辑
        }
        // JVM / 非 Android 环境回退到 NIO unix 属性 + stat 512B 块数（Linux 单测可用）
        runCatching {
            val p = Paths.get(path)
            val opts = if (followSymlink) emptyArray() else arrayOf(LinkOption.NOFOLLOW_LINKS)
            val attrs = Files.readAttributes(p, "unix:ino,dev,nlink,isDirectory,isSymbolicLink,size", *opts)
            val ino = (attrs["ino"] as? Number)?.toLong() ?: 0L
            val dev = (attrs["dev"] as? Number)?.toLong() ?: 0L
            val nlink = (attrs["nlink"] as? Number)?.toLong() ?: 1L
            val isDir = attrs["isDirectory"] as? Boolean ?: false
            val isSymlink = attrs["isSymbolicLink"] as? Boolean ?: false
            val blocks = queryUnixBlocksJvm(path, followSymlink)
            val blocksBytes = if (blocks != null) {
                if (blocks > 0L) blocks * 512L else 0L
            } else {
                (attrs["size"] as? Number)?.toLong() ?: 0L
            }
            return EntryStat(
                dev = dev,
                ino = ino,
                nlink = nlink,
                blocksBytes = blocksBytes,
                isDirectory = isDir,
                isSymlink = isSymlink,
            )
        }
        // 最终兜底（非 Unix 文件系统）
        val f = File(path)
        if (!f.exists()) return null
        return EntryStat(
            dev = 0L,
            ino = 0L,
            nlink = 1L,
            blocksBytes = if (f.isDirectory) 0L else f.length(),
            isDirectory = f.isDirectory,
            isSymlink = false,
        )
    }

    private fun queryUnixBlocksJvm(path: String, followSymlink: Boolean): Long? = runCatching {
        val cmd = if (followSymlink) arrayOf("stat", "-L", "-c", "%b", path) else arrayOf("stat", "-c", "%b", path)
        val proc = ProcessBuilder(*cmd).redirectErrorStream(true).start()
        val out = proc.inputStream.bufferedReader().readText().trim()
        if (proc.waitFor() == 0) out.toLongOrNull() else null
    }.getOrNull()

    fun deleteRecursively(path: String): Boolean = runCatching { File(path).deleteRecursively() }.getOrElse { false }

    fun readText(path: String): String = runCatching { File(path).readText() }.getOrElse { "" }
}
