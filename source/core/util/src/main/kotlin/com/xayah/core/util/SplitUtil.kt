package com.xayah.core.util

import com.xayah.core.util.command.BaseUtil
import com.xayah.core.util.model.ShellResult
import java.io.File

/**
 * 云端分卷：归档超过阈值时切成多卷上传（绕开网盘/云盘的单文件大小限制），恢复时按序合并。
 *
 * 命名：`<归档名>.part.aaa` / `.aab` / …（toybox `split -a 3`，字母后缀；字典序 == 字节序）
 * 一致性：split 按输入顺序切、cat 按同名顺序拼回，结果与原始文件逐字节一致
 * （2026-09-18 真机实测 5 MiB 文件切 2 MiB/卷 → aaa/aab/aac，拼回后 cmp 一致）。
 *
 * 本地备份不受影响：始终保留完整归档，分卷只存在于「上传/下载的搬运过程」中。
 */
object SplitUtil {
    const val PART_INFIX = ".part."
    private const val SUFFIX_LEN = 3

    data class ValidatedArchivePlan(
        val archive: File,
        val archiveName: String,
        val partFiles: List<File>,
        val parts: List<FileSnapshotChainUtil.ObjectPart>,
        val totalSize: Long,
        val md5: String,
        val sidecarText: String,
    )

    /** 仅严格匹配 `<archiveName>.part.[a-z]{3}`，不接受额外尾缀或大小写变体。 */
    fun isPartOf(fileName: String, archiveName: String): Boolean {
        val prefix = "$archiveName$PART_INFIX"
        if (!fileName.startsWith(prefix)) return false
        val suffix = fileName.substring(prefix.length)
        return suffix.length == SUFFIX_LEN && suffix.all { it in 'a'..'z' }
    }

    /** 严格大于阈值才分卷；等于阈值或关闭分卷时保持完整归档。 */
    fun shouldSplit(archiveBytes: Long, thresholdBytes: Long): Boolean =
        thresholdBytes > 0L && archiveBytes > thresholdBytes

    internal fun shellQuote(arg: String): String = "'${arg.replace("'", "'\"'\"'")}'"

    /** 按 [bytes] 字节/卷切分 [src]，分卷落在同目录（名前缀 `<src>.part.`） */
    suspend fun split(src: String, bytes: Long): ShellResult {
        require(bytes > 0L) { "Split size must be positive: $bytes" }
        require(src.isNotEmpty()) { "Split source path must not be empty" }
        return BaseUtil.executeWithTimeout(
            "split",
            "-b", bytes.toString(),
            "-a", SUFFIX_LEN.toString(),
            shellQuote(src),
            shellQuote("$src$PART_INFIX"),
            log = false,
            timeoutMs = ExecutionTimeoutUtil.LONG_SHELL_TIMEOUT_MS,
        )
    }

    /** 列出该归档在本地同目录下的分卷，按名字排序（== 按字节顺序） */
    fun listParts(archivePath: String): List<String> {
        val file = File(archivePath)
        val dir = file.parent ?: return emptyList()
        val name = file.name
        return File(dir).list()
            ?.filter { isPartOf(it, name) }
            ?.sorted()
            ?.map { File(dir, it).path }
            .orEmpty()
    }

    /**
     * 严格核对一次打包/分卷产物，供快照对象构造和上传前校验共用。
     *
     * - 未超阈值：只允许完整归档本身作为一个对象分卷。
     * - 超阈值：只允许严格命名、升序、无重复、非空的 `.part.aaa/.aab/...` 分卷。
     * - 所有分卷大小之和必须等于完整归档，且按序拼接后的 MD5 必须等于完整归档的整体 MD5。
     */
    fun validateArchivePlan(
        archive: File,
        partPaths: List<String>,
        thresholdBytes: Long,
    ): ValidatedArchivePlan {
        require(archive.isFile) { "Archive is missing or not a file: ${archive.path}" }
        val archiveSize = archive.length()
        require(archiveSize > 0L) { "Archive is empty: ${archive.path}" }
        val expectSplit = shouldSplit(archiveSize, thresholdBytes)
        val archiveName = archive.name
        val partFiles = partPaths.map { File(it) }

        if (expectSplit) {
            require(partFiles.size >= 2) { "Split archive has no parts: ${archive.path}" }
            val names = partFiles.map { it.name }
            require(names.size == names.toSet().size) { "Duplicate split part name" }
            require(names == names.sorted()) { "Split parts are not in strict lexical order" }
            require(names.all { isPartOf(it, archiveName) }) { "Invalid split part name" }
            names.forEachIndexed { index, name ->
                val ordinal = name.takeLast(SUFFIX_LEN).fold(0) { value, c -> value * 26 + (c - 'a') }
                require(index == ordinal) { "Missing split part before $name" }
            }
        } else {
            require(partFiles.size == 1 && partFiles.single().absoluteFile == archive.absoluteFile) {
                "Unsplit archive must contain exactly the full archive"
            }
        }

        partFiles.forEach { part ->
            require(part.isFile) { "Missing archive part: ${part.path}" }
            require(part.length() > 0L) { "Archive part is empty: ${part.path}" }
        }
        val totalSize = partFiles.sumOf { it.length() }
        require(totalSize == archiveSize) {
            "Archive part total size mismatch: expected=$archiveSize actual=$totalSize"
        }
        val md5 = SnapshotCommitCoordinator.combinedMd5(partFiles)
        val fullMd5 = if (expectSplit) SnapshotCommitCoordinator.combinedMd5(listOf(archive)) else md5
        require(md5 == fullMd5) { "Archive part content md5 mismatch" }

        return ValidatedArchivePlan(
            archive = archive,
            archiveName = archiveName,
            partFiles = partFiles,
            parts = partFiles.map { FileSnapshotChainUtil.ObjectPart(name = it.name, size = it.length()) },
            totalSize = totalSize,
            md5 = md5,
            sidecarText = "$md5  $archiveName",
        )
    }

    /**
     * 流式分卷场景下的产物校验：不要求磁盘上同时存在完整的 [archive] 文件，
     * 避免 52GB 完整归档与 52GB 分卷并存导致 ~110GB 磁盘暂存峰值。
     */
    fun validateStreamingArchivePlan(
        archive: File,
        partPaths: List<String>,
        thresholdBytes: Long,
        precomputedMd5: String? = null,
    ): ValidatedArchivePlan {
        val archiveName = archive.name
        val partFiles = partPaths.map { File(it) }
        require(partFiles.isNotEmpty()) { "Streaming archive has no parts: ${archive.path}" }
        partFiles.forEach { part ->
            require(part.isFile) { "Missing archive part: ${part.path}" }
            require(part.length() > 0L) { "Archive part is empty: ${part.path}" }
        }
        val totalSize = partFiles.sumOf { it.length() }
        require(totalSize > 0L) { "Archive is empty: ${archive.path}" }
        val expectSplit = shouldSplit(totalSize, thresholdBytes)

        if (expectSplit) {
            require(partFiles.size >= 2) { "Split archive has fewer than 2 parts: ${archive.path}" }
            val names = partFiles.map { it.name }
            require(names.size == names.toSet().size) { "Duplicate split part name" }
            require(names == names.sorted()) { "Split parts are not in strict lexical order" }
            require(names.all { isPartOf(it, archiveName) }) { "Invalid split part name" }
            names.forEachIndexed { index, name ->
                val ordinal = name.takeLast(SUFFIX_LEN).fold(0) { value, c -> value * 26 + (c - 'a') }
                require(index == ordinal) { "Missing split part before $name" }
            }
        } else {
            require(partFiles.size == 1 && partFiles.single().absoluteFile == archive.absoluteFile) {
                "Unsplit archive must contain exactly the full archive"
            }
        }

        val md5 = precomputedMd5 ?: SnapshotCommitCoordinator.combinedMd5(partFiles)
        return ValidatedArchivePlan(
            archive = archive,
            archiveName = archiveName,
            partFiles = partFiles,
            parts = partFiles.map { FileSnapshotChainUtil.ObjectPart(name = it.name, size = it.length()) },
            totalSize = totalSize,
            md5 = md5,
            sidecarText = "$md5  $archiveName",
        )
    }

    /**
     * 按顺序把分卷合并成 [dst]（逐字节还原），返回是否成功（长度等于各卷之和）。
     *
     * 用 Kotlin 流拼接、不走 `sh -c "cat … > dst"`：App 的 shell 包装会在命令尾部追加
     * `__RET=$?;echo <uuid>;echo <uuid> >&2;echo $__RET;unset __RET` 哨兵，命令行里的 `>`
     * 会把这个哨兵写进目标文件、`cat` 的真实输出反而丢失（2026-09-18 真机实测：
     * 1.73 GB 的合并结果只有 121 字节，内容就是哨兵文本）。
     */
    suspend fun merge(parts: List<String>, dst: String): Boolean = withIOContext {
        File(dst).outputStream().use { out ->
            parts.forEach { part ->
                File(part).inputStream().use { input ->
                    input.copyTo(out, DEFAULT_BUFFER_SIZE * 16)
                }
            }
            out.flush()
        }
        File(dst).length() == totalBytes(parts)
    }

    /** 合并所需的目标大小（各卷之和），用于进度计算 */
    fun totalBytes(parts: List<String>): Long = parts.sumOf { File(it).length() }
}
