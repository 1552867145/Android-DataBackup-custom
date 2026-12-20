package com.xayah.core.util

import java.io.File
import java.io.InputStream
import java.io.OutputStream
import java.io.StringWriter
import java.io.Writer
import java.nio.file.Files

/**
 * 文件级增量快照的严格远端存储抽象。
 *
 * 约定：
 * - 任何网络、认证、协议或解析失败都必须抛异常，不能吞掉。
 * - 只有明确确认“不存在”时才允许返回 null/false。
 * - 对象文件不可变：writeNew / uploadNew 系列方法 在目标已存在时必须失败，绝不能覆盖。
 * - openInputStreamStrict 返回的流必须按远端实际字节读取，调用方负责关闭；不得整文件载入内存。
 * - 该接口不依赖 Android/CloudClient，便于在 JVM 单测中用 fake 完整验证提交顺序与失败回滚。
 */
interface SnapshotRemoteStore {
    data class RemoteEntry(
        val name: String,
        val size: Long,
        val isDirectory: Boolean,
    )

    /** 严格存在性：只有明确不存在才返回 false；网络/认证错误必须抛出。 */
    fun existsStrict(path: String): Boolean

    /**
     * 列出目录的直接子项。
     * 目录明确不存在时返回 null；其他任何错误必须抛出。
     */
    fun listEntriesStrict(dir: String): List<RemoteEntry>?

    /** 读取 UTF-8 文本。文件明确不存在时返回 null；其他任何错误必须抛出。 */
    fun readTextStrict(path: String): String?

    /**
     * 打开远端文件的只读流。文件明确不存在时返回 null；其他任何错误必须抛出。
     * 调用方负责关闭；实现不得把整个对象合并或整体缓存到内存。
     */
    fun openInputStreamStrict(path: String): InputStream?

    /** 写入一个尚不存在的文本文件；目标已存在时必须失败，绝不覆盖。 */
    fun writeNewTextStrict(path: String, text: String)

    /** Produce immutable UTF-8 text without materializing the whole manifest in memory.
     * Production WebDAV spools to a local file and streams the PUT. The default retains
     * compatibility with small in-memory test stores; large stores must override it.
     */
    fun writeNewTextStreamStrict(path: String, producer: (Writer) -> Unit) {
        val writer = StringWriter()
        producer(writer)
        writeNewTextStrict(path, writer.toString())
    }

    /**
     * Produce immutable binary bytes (e.g. zstd-compressed manifest) without materializing
     * the whole payload in memory. Backends may override to stream directly; the default
     * spools to a temp file named after [path] and delegates to [uploadNewFileStrict].
     */
    fun writeNewBytesStreamStrict(
        path: String,
        contentType: String = "application/octet-stream",
        producer: (OutputStream) -> Unit,
    ) {
        val normalized = path.trimEnd('/')
        val name = normalized.substringAfterLast('/')
        val parent = normalized.substringBeforeLast('/', "")
        require(name.isNotEmpty()) { "Invalid remote path: $path" }
        val tempDir = Files.createTempDirectory("snapshot-bytes-").toFile()
        val spool = File(tempDir, name)
        try {
            spool.outputStream().buffered(64 * 1024).use(producer)
            uploadNewFileStrict(spool, parent)
        } finally {
            runCatching { spool.delete() }
            runCatching { tempDir.delete() }
        }
    }

    /** 将本地文件上传到 remoteDir（远端文件名取 localFile.name）；目标已存在时必须失败。 */
    fun uploadNewFileStrict(localFile: File, remoteDir: String, onUploading: (Long, Long) -> Unit = { _, _ -> })

    /**
     * 替换一个文本文件（仅用于可变 head 指针）。
     * 实现应尽量采用“先写临时文件并校验，再替换”的方式；失败时尽量保留原内容。
     */
    fun replaceTextStrict(path: String, text: String)

    /**
     * Compare-and-swap 替换一个文本文件（仅用于可变 head 指针）。
     * 仅当远端当前内容严格等于 [expectedText]（null 表示尚不存在）时才写入 [newText]；
     * 若远端已被并发或外部改动，必须抛出异常拒绝静默覆盖。
     */
    fun replaceTextIfMatchStrict(path: String, expectedText: String?, newText: String) {
        val current = readTextStrict(path)
        if (current != expectedText) {
            throw SnapshotStoreException("Head CAS mismatch for $path")
        }
        replaceTextStrict(path, newText)
    }

    /**
     * 合规清理已可安全结案的 head 发布残留恢复记录。
     * 返回 true 表示存在残留记录且已清理完成；返回 false 表示无残留记录。
     * 若远端状态存在冲突或不可安全结案，必须抛出异常，绝不盲目删除。
     */
    fun settlePendingHeadRecoveryStrict(headPath: String): Boolean = false

    fun deleteFileStrict(path: String)

    fun deleteDirRecursivelyStrict(dir: String)

    fun mkdirsStrict(dir: String)

    /**
     * Optional transfer metrics hook for logging. Backends that do not track
     * transfer counts/bytes return null.
     */
    fun measureTransfers(): (() -> String)? = null

    /**
     * Read-only maintenance reader for preview and GC restore guard.
     * Unknown backends default to a generic read-only adapter over this store.
     */
    fun maintenanceReader(remote: String): PackageMaintenanceReadStore =
        SnapshotRemoteStoreMaintenanceReader(this, remote)

    /**
     * Whether this backend is explicitly qualified for destructive maintenance (GC deletion).
     * Unknown backends default to false (preview-only, no deletion).
     */
    val supportsMaintenanceDeletion: Boolean
        get() = false
}
