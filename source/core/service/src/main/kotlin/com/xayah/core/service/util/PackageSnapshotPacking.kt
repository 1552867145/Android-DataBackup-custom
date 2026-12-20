package com.xayah.core.service.util

import android.os.ParcelFileDescriptor
import com.xayah.core.rootservice.service.RemoteRootService
import com.xayah.core.util.FileSnapshotChainUtil as Chain
import com.xayah.core.util.SnapshotCommitCoordinator
import com.xayah.core.util.SnapshotTar
import com.xayah.core.util.SplitUtil
import com.xayah.core.util.SymbolUtil.shellQuote
import com.xayah.core.util.command.BaseUtil
import java.io.File
import java.io.IOException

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
        val command = buildPackCommand(source, list.path, archive.path, compressor, tarStatus.path)
        val result = BaseUtil.executeWithTimeout(
            command,
            timeoutMs = com.xayah.core.util.ExecutionTimeoutUtil.LONG_SHELL_TIMEOUT_MS,
        )
        if (!result.isSuccess) return Result(packingFailure = IOException(
            "Snapshot tar failed $description object=$objectId source=$source archive=${archive.path} " +
                "exit=${result.code} output=${result.outString.take(2000)}"))

        val members = object : AbstractList<SnapshotTar.Member>() {
            override val size: Int get() = files.size
            override fun get(index: Int): SnapshotTar.Member = files[index].let {
                SnapshotTar.Member(it.path, it.size, requireNotNull(it.contentSha256) {
                    "Snapshot payload SHA256 missing path=${it.path} type=${it.type} size=${it.size} object=$objectId source=$source"
                }, null)
            }
        }
        SnapshotTar.writePlan(list.outputStream(), members)
        val verified = ParcelFileDescriptor.open(archive, ParcelFileDescriptor.MODE_READ_ONLY).use { input ->
            ParcelFileDescriptor.open(list, ParcelFileDescriptor.MODE_READ_ONLY).use { expected ->
                root.verifySnapshotArchive(input, expected, compressionType)
            }
        }
        if (verified.changes.isNotEmpty()) return Result(changedPaths = verified.changes.mapTo(linkedSetOf()) { it.path })

        val paths = if (SplitUtil.shouldSplit(archive.length(), splitThreshold)) {
            val split = SplitUtil.split(archive.path, splitThreshold)
            check(split.isSuccess) { "Snapshot split failed object=$objectId archive=${archive.path} actualSize=${archive.length()} threshold=$splitThreshold output=${split.outString.take(2000)}" }
            SplitUtil.listParts(archive.path)
        } else listOf(archive.path)
        val plan = SplitUtil.validateArchivePlan(archive, paths, splitThreshold)
        return Result(upload = SnapshotCommitCoordinator.UploadObject(
            Chain.SnapshotObject(objectId, archive.name, plan.md5, plan.totalSize, plan.parts),
            plan.partFiles.associateBy { it.name }, plan.sidecarText,
        ))
    }
}
