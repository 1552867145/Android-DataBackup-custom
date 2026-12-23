package com.xayah.core.util

import java.io.File
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import java.io.StringWriter
import java.io.Writer
import java.util.UUID

/**
 * 单卷写入阶段连续在近似相同的字节偏移处停滞超时时抛出，
 * 提示上层跳过无意义的同尺寸死循环，执行自适应单卷重切或保留断点。
 */
open class UploadRepeatedStallException(
    val remotePath: String,
    val stalledAtBytes: Long,
    val expectedBytes: Long,
    val repeatCount: Int,
    message: String,
    cause: Throwable? = null,
) : IOException(message, cause)

/**
 * 自适应单卷重切后，子卷再次在与父卷近似相同的“原分卷绝对字节偏移”处停滞时抛出。
 * 表明停滞绑定于固定字节范围/内容特征（或等量硬墙），而非单卷大小上限，继续重切无法绕过。
 */
class UploadFixedOffsetStallException(
    remotePath: String,
    stalledAtBytes: Long,
    expectedBytes: Long,
    repeatCount: Int,
    val originPartName: String,
    val originOffsetBytes: Long,
    val absoluteOriginStallOffset: Long,
    val previousAbsoluteOriginStallOffset: Long,
    message: String,
    cause: Throwable? = null,
) : UploadRepeatedStallException(
    remotePath = remotePath,
    stalledAtBytes = stalledAtBytes,
    expectedBytes = expectedBytes,
    repeatCount = repeatCount,
    message = message,
    cause = cause,
)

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
        val tmpRoot = File(System.getProperty("java.io.tmpdir") ?: ".")
        val tempDir = File(tmpRoot, "snapshot-bytes-${UUID.randomUUID()}").apply {
            if (!mkdirs()) throw IOException("Failed to create temp directory: $path")
        }
        val spool = File(tempDir, name)
        try {
            spool.outputStream().buffered(64 * 1024).use(producer)
            uploadNewFileStrict(spool, parent)
        } finally {
            runCatching { spool.delete() }
            runCatching { tempDir.delete() }
        }
    }

    /**
     * 严格不可变对象上传选项（M2 批量预检 + P2 归属证明定向删残卷 + 同位重复停滞快速中止）。
     *
     * @param skipInitialExistsCheck 调用方已通过目录批量列表确认目标不存在，首次尝试（attempt == 0）
     *   跳过逐卷 PROPFIND existsStrict，依赖 `If-None-Match: *` 防覆盖；重试（attempt > 0）时再探测远端。
     * @param ownedUnreferencedTarget 调用方已证明目标属于本次独占且未提交的对象目录且此前不存在，
     *   允许在本次上传中途失败留下 0 字节/截断残卷时定向删除该残卷并重试；对非本次创建的对象恒为 false。
     * @param onStatus 上传过程中退避重试、残卷清理、流控等待的状态回调。
     * @param abortOnRepeatedSameOffsetStall 当单卷在写入阶段连续于近似相同中段字节位停滞达到
     *   [repeatedStallAbortThreshold] 次时，提前抛出 [UploadRepeatedStallException] 交由上层自适应重切。
     * @param minMidStreamStallBytes 触发同位重复停滞判定的最小已写字节门槛（避免 0 字节纯断网误触发）。
     * @param repeatedStallAbortThreshold 连续同位停滞达到该次数即中止单卷死循环（默认 2 次）。
     */
    data class UploadOptions(
        val skipInitialExistsCheck: Boolean = false,
        val ownedUnreferencedTarget: Boolean = false,
        val onStatus: (String) -> Unit = {},
        val abortOnRepeatedSameOffsetStall: Boolean = false,
        val minMidStreamStallBytes: Long = DEFAULT_MIN_MID_STREAM_STALL_BYTES,
        val repeatedStallAbortThreshold: Int = DEFAULT_REPEATED_STALL_ABORT_THRESHOLD,
    ) {
        companion object {
            const val DEFAULT_MIN_MID_STREAM_STALL_BYTES: Long = 32L * 1024L * 1024L
            const val DEFAULT_REPEATED_STALL_ABORT_THRESHOLD: Int = 2
        }
    }

    /** 将本地文件上传到 remoteDir（远端文件名取 localFile.name）；目标已存在时必须失败。 */
    fun uploadNewFileStrict(localFile: File, remoteDir: String, onUploading: (Long, Long) -> Unit = { _, _ -> })

    /** 带 M2/P2 语义的不可变文件上传；未重写的后端默认回退到 [uploadNewFileStrict]。 */
    fun uploadNewFileStrict(
        localFile: File,
        remoteDir: String,
        options: UploadOptions,
        onUploading: (Long, Long) -> Unit = { _, _ -> },
    ) {
        uploadNewFileStrict(localFile, remoteDir, onUploading)
    }

    /** 配置基础卷间间隔（T1，毫秒，0 表示默认自适应无基础延迟）。 */
    fun configureUploadPacing(baseInterPartDelayMs: Long) {}

    /** 在多卷上传的非首卷之间执行自适应卷间停顿（T3 + T1）。 */
    fun awaitInterPartPacing(partIndex: Int, onStatus: (String) -> Unit = {}) {}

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
