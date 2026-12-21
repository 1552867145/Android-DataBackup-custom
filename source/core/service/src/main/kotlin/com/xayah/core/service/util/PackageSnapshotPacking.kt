package com.xayah.core.service.util

import android.os.ParcelFileDescriptor
import com.xayah.core.rootservice.service.RemoteRootService
import com.xayah.core.util.FileSnapshotChainUtil as Chain
import com.xayah.core.util.SnapshotCommitCoordinator
import com.xayah.core.util.SnapshotTar
import com.xayah.core.util.SplitUtil
import com.xayah.core.util.SymbolUtil.shellQuote
import com.xayah.core.util.command.BaseUtil
import com.xayah.core.util.command.SELinux
import com.xayah.core.util.model.ShellResult
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import java.io.File
import java.io.IOException
import java.security.MessageDigest

/** The production packer is also used by the fixed-directory Android acceptance fixture. */
object PackageSnapshotPacking {
    data class Result(
        val upload: SnapshotCommitCoordinator.UploadObject? = null,
        val changedPaths: Set<String> = emptySet(),
        val packingFailure: Exception? = null,
    )

    internal fun buildPackCommand(
        source: String,
        listPath: String,
        archivePath: String,
        compressor: String,
        tarStatusPath: String,
    ): String {
        val tarCmd = "tar --format=gnu --hard-dereference --no-recursion -cf - -C " +
            "${shellQuote(source)} --null -T ${shellQuote(listPath)}"
        if (compressor.isEmpty()) {
            return "$tarCmd > ${shellQuote(archivePath)}"
        }
        val status = shellQuote(tarStatusPath)
        return "(rm -f $status && ($tarCmd; rc=\$?; printf '%s\\n' \"\$rc\" > $status; exit \"\$rc\") " +
            "| $compressor > ${shellQuote(archivePath)}; comp_rc=\$?; " +
            "tar_rc=\$(cat $status 2>/dev/null || echo 1); rm -f $status; " +
            "if [ \"\$tar_rc\" -ne 0 ]; then exit \"\$tar_rc\"; fi; exit \"\$comp_rc\")"
    }

    /**
     * 流式分卷打包命令：`tar [| compressor] | split -b <threshold> -a 3 - <archive>.part.`
     * 避免完整归档（~52GB）与分卷（~52GB）在本地磁盘同时存在导致 ~110GB 暂存峰值。
     */
    internal fun buildStreamingSplitPackCommand(
        source: String,
        listPath: String,
        archivePath: String,
        compressor: String,
        splitThreshold: Long,
        tarStatusPath: String,
        compStatusPath: String,
    ): String {
        if (splitThreshold <= 0L) {
            return buildPackCommand(source, listPath, archivePath, compressor, tarStatusPath)
        }
        val tarCmd = "tar --format=gnu --hard-dereference --no-recursion -cf - -C " +
            "${shellQuote(source)} --null -T ${shellQuote(listPath)}"
        val splitCmd = "split -b $splitThreshold -a 3 - ${shellQuote("$archivePath${SplitUtil.PART_INFIX}")}"
        val tarStatus = shellQuote(tarStatusPath)
        if (compressor.isEmpty()) {
            return "(rm -f $tarStatus && ($tarCmd; rc=\$?; printf '%s\\n' \"\$rc\" > $tarStatus; exit \"\$rc\") " +
                "| $splitCmd; split_rc=\$?; " +
                "tar_rc=\$(cat $tarStatus 2>/dev/null || echo 1); rm -f $tarStatus; " +
                "if [ \"\$tar_rc\" -ne 0 ]; then exit \"\$tar_rc\"; fi; exit \"\$split_rc\")"
        }
        val compStatus = shellQuote(compStatusPath)
        return "(rm -f $tarStatus $compStatus && " +
            "($tarCmd; rc=\$?; printf '%s\\n' \"\$rc\" > $tarStatus; exit \"\$rc\") " +
            "| ($compressor; rc=\$?; printf '%s\\n' \"\$rc\" > $compStatus; exit \"\$rc\") " +
            "| $splitCmd; split_rc=\$?; " +
            "tar_rc=\$(cat $tarStatus 2>/dev/null || echo 1); " +
            "comp_rc=\$(cat $compStatus 2>/dev/null || echo 1); " +
            "rm -f $tarStatus $compStatus; " +
            "if [ \"\$tar_rc\" -ne 0 ]; then exit \"\$tar_rc\"; fi; " +
            "if [ \"\$comp_rc\" -ne 0 ]; then exit \"\$comp_rc\"; fi; " +
            "exit \"\$split_rc\")"
    }

    suspend fun pack(
        root: RemoteRootService, directory: File, source: String, files: List<Chain.SnapshotEntry>,
        objectId: String, archiveName: String, compressionType: String, compressor: String,
        splitThreshold: Long, description: String,
    ): Result {
        val archive = File(directory, archiveName)
        val list = File(directory, "paths")
        list.outputStream().buffered().use { out ->
            for (entry in files) {
                out.write(entry.path.toByteArray(Charsets.UTF_8))
                out.write(0)
            }
        }
        val tarStatus = File(directory, "tar.exit")
        val compStatus = File(directory, "comp.exit")
        val command = buildStreamingSplitPackCommand(
            source = source,
            listPath = list.path,
            archivePath = archive.path,
            compressor = compressor,
            splitThreshold = splitThreshold,
            tarStatusPath = tarStatus.path,
            compStatusPath = compStatus.path,
        )
        val result = BaseUtil.executeWithTimeout(
            command,
            timeoutMs = com.xayah.core.util.ExecutionTimeoutUtil.LONG_SHELL_TIMEOUT_MS,
        )
        if (!result.isSuccess) return Result(packingFailure = IOException(
            "Snapshot tar failed $description object=$objectId source=$source archive=${archive.path} " +
                "exit=${result.code} output=${result.outString.take(2000)}"))

        val partPaths = finalizePackedParts(
            directory = directory,
            archive = archive,
            splitThreshold = splitThreshold,
            description = description,
            objectId = objectId,
            source = source,
        )
        val partFiles = partPaths.map { File(it) }

        val members = object : AbstractList<SnapshotTar.Member>() {
            override val size: Int get() = files.size
            override fun get(index: Int): SnapshotTar.Member = files[index].let {
                SnapshotTar.Member(it.path, it.size, requireNotNull(it.contentSha256) {
                    "Snapshot payload SHA256 missing path=${it.path} type=${it.type} size=${it.size} object=$objectId source=$source"
                }, null)
            }
        }
        SnapshotTar.writePlan(list.outputStream(), members)
        val (verified, md5) = try {
            verifyPartsAndDigest(root, partFiles, list, compressionType)
        } catch (e: IllegalArgumentException) {
            return Result(packingFailure = IOException("Archive verification detected mid-pack change: ${e.message}", e))
        }
        if (verified.changes.isNotEmpty()) return Result(changedPaths = verified.changes.mapTo(linkedSetOf()) { it.path })

        val plan = SplitUtil.validateStreamingArchivePlan(
            archive = archive,
            partPaths = partPaths,
            thresholdBytes = splitThreshold,
            precomputedMd5 = md5,
        )
        return Result(upload = SnapshotCommitCoordinator.UploadObject(
            Chain.SnapshotObject(objectId, archive.name, plan.md5, plan.totalSize, plan.parts),
            plan.partFiles.associateBy { it.name }, plan.sidecarText, preverifiedMd5 = true,
        ))
    }

    /**
     * 收敛 root shell 产出的归档/分卷归属、权限（0600）与 SELinux 上下文到应用自身，
     * 再在单卷未超阈值时零拷贝回正为完整归档名。
     *
     * 必须在 [File.renameTo] 与 [verifyPartsAndDigest]（`part.inputStream()`）之前完成：
     * 真机 KernelSU 等环境下 root shell 会继承应用 Zygote 的 `umask 0077`（产出 `root 0600`）
     * 且运行在无 MCS 类别的 `u:r:su:s0` 域，导致 app 进程 `open(O_RDONLY)` 报 `EACCES`。
     */
    internal suspend fun finalizePackedParts(
        directory: File,
        archive: File,
        splitThreshold: Long,
        description: String,
        objectId: String,
        source: String,
        adoptFiles: suspend (File, List<String>) -> ShellResult = { dir, paths ->
            SELinux.adoptAppPrivateFiles(referenceDir = dir, files = paths.map(::File))
        },
    ): List<String> {
        val rawParts = if (splitThreshold > 0L) {
            SplitUtil.listParts(archive.path)
        } else {
            listOf(archive.path)
        }
        if (rawParts.isEmpty()) {
            throw IOException(
                "Snapshot pack produced no archive parts $description object=$objectId source=$source archive=${archive.path}"
            )
        }
        val adoptResult = adoptFiles(directory, rawParts)
        if (!adoptResult.isSuccess) {
            throw IOException(
                "Snapshot archive permission convergence failed $description object=$objectId source=$source archive=${archive.path} " +
                    "parts=${rawParts.size} exit=${adoptResult.code} output=${adoptResult.outString.take(2000)}"
            )
        }
        return if (splitThreshold > 0L &&
            rawParts.size == 1 &&
            !SplitUtil.shouldSplit(File(rawParts[0]).length(), splitThreshold)
        ) {
            val single = File(rawParts[0])
            check(single.renameTo(archive)) {
                "Failed to rename single split part ${single.path} to ${archive.path}"
            }
            listOf(archive.path)
        } else {
            rawParts
        }
    }

    /**
     * 将分卷按序通过管道流式送入 [RemoteRootService.verifySnapshotArchive] 校验，
     * 并在同一遍读取中计算整体 MD5，避免二次重读 52GB 分卷。
     */
    private suspend fun verifyPartsAndDigest(
        root: RemoteRootService,
        partFiles: List<File>,
        planFile: File,
        compressionType: String,
    ): Pair<SnapshotTar.VerificationResult, String> = coroutineScope {
        val pipe = ParcelFileDescriptor.createPipe()
        val readEnd = pipe[0]
        val writeEnd = pipe[1]
        val writer = async(Dispatchers.IO) {
            val digest = MessageDigest.getInstance("MD5")
            val buffer = ByteArray(256 * 1024)
            ParcelFileDescriptor.AutoCloseOutputStream(writeEnd).use { out ->
                for (part in partFiles) {
                    part.inputStream().use { input ->
                        while (true) {
                            val n = input.read(buffer)
                            if (n <= 0) break
                            digest.update(buffer, 0, n)
                            out.write(buffer, 0, n)
                        }
                    }
                }
                out.flush()
            }
            digest.digest().joinToString("") { "%02x".format(it) }
        }
        val verified = try {
            readEnd.use { input ->
                ParcelFileDescriptor.open(planFile, ParcelFileDescriptor.MODE_READ_ONLY).use { expected ->
                    root.verifySnapshotArchive(input, expected, compressionType)
                }
            }
        } catch (t: Throwable) {
            writer.cancel()
            runCatching { writeEnd.close() }
            throw t
        }
        verified to writer.await()
    }
}
