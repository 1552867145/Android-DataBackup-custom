package com.xayah.core.util

import com.google.gson.GsonBuilder
import com.google.gson.reflect.TypeToken
import java.io.File

/**
 * 抑制无变化/失败备份后重复上传 PostProcessing 附带文件（M4：DataBackup.apk / icon.tar / configurations.json）。
 *
 * 后端无关、基于本地 SHA-256 摘要缓存 + 远端存在性核验：
 * 1. 本次任务全失败（0 成功且存在失败）时，立即跳过无关附带文件上传（0 网络请求，避免风控期补刀）。
 * 2. 所有应用均无变化且附带文件 SHA-256 与上次成功上传完全一致时，直接跳过重复覆盖。
 * 3. 有应用发生变化但附带文件本身未变（如 DataBackup.apk / icon.tar）时，仅做一次轻量大小核验：
 *    若远端同名文件仍存在且大小一致则跳过重传；若远端缺失或大小不符则自动补传自愈。
 */
class PostProcessingUploadTracker(
    private val stateFile: File,
    private val clockMs: () -> Long = System::currentTimeMillis,
) {
    data class Record(
        val sha256: String,
        val size: Long,
        val updatedAt: Long,
    )

    data class Decision(
        val shouldUpload: Boolean,
        val reason: String,
        val sha256: String? = null,
        val size: Long = 0L,
    )

    private val gson = GsonBuilder().disableHtmlEscaping().create()
    private val lock = Any()

    fun key(cloudName: String, remotePath: String, remoteDir: String, fileName: String): String =
        listOf(
            cloudName.trim(),
            remotePath.trim().trim('/'),
            remoteDir.trim().trim('/'),
            fileName.trim(),
        ).joinToString("|")

    fun evaluate(
        localFile: File,
        cloudName: String,
        remotePath: String,
        remoteDir: String,
        taskSuccessCount: Int,
        taskFailureCount: Int,
        taskHadAnyMutation: Boolean,
        remoteSizeProbe: (remoteFilePath: String) -> Long?,
    ): Decision {
        if (taskSuccessCount <= 0 && taskFailureCount > 0) {
            return Decision(
                shouldUpload = false,
                reason = "M4: Skipped auxiliary upload (${localFile.name}) because package backup task failed (success=0, failed=$taskFailureCount)",
            )
        }
        if (!localFile.isFile || localFile.length() <= 0L) {
            return Decision(
                shouldUpload = true,
                reason = "Local file missing or empty; delegating to standard upload handler",
            )
        }
        val size = localFile.length()
        val sha256 = runCatching { SnapshotCheckpointStore.sha256File(localFile) }.getOrNull()
            ?: return Decision(
                shouldUpload = true,
                reason = "Unable to hash local auxiliary file ${localFile.name}; delegating to standard upload handler",
            )
        val entryKey = key(cloudName, remotePath, remoteDir, localFile.name)
        val cached = synchronized(lock) { loadAllLocked()[entryKey] }
        if (cached != null && cached.size == size && cached.sha256.equals(sha256, ignoreCase = true)) {
            if (!taskHadAnyMutation) {
                return Decision(
                    shouldUpload = false,
                    reason = "M4: Skipped redundant upload of ${localFile.name} (backup unchanged, sha256=${sha256.take(12)}, size=$size)",
                    sha256 = sha256,
                    size = size,
                )
            }
            val remoteFile = "${remoteDir.trimEnd('/')}/${localFile.name}"
            val remoteSize = runCatching { remoteSizeProbe(remoteFile) }.getOrNull()
            if (remoteSize == size) {
                return Decision(
                    shouldUpload = false,
                    reason = "M4: Skipped unchanged auxiliary upload of ${localFile.name} (sha256=${sha256.take(12)}, verified remote size=$size)",
                    sha256 = sha256,
                    size = size,
                )
            }
            return Decision(
                shouldUpload = true,
                reason = "Remote ${localFile.name} missing or size changed (remote=$remoteSize vs local=$size); re-uploading",
                sha256 = sha256,
                size = size,
            )
        }
        return Decision(
            shouldUpload = true,
            reason = "Content changed or first upload for ${localFile.name} (sha256=${sha256.take(12)}, size=$size)",
            sha256 = sha256,
            size = size,
        )
    }

    fun recordUploaded(
        cloudName: String,
        remotePath: String,
        remoteDir: String,
        fileName: String,
        sha256: String,
        size: Long,
    ) = synchronized(lock) {
        val map = loadAllLocked().toMutableMap()
        map[key(cloudName, remotePath, remoteDir, fileName)] = Record(
            sha256 = sha256,
            size = size,
            updatedAt = clockMs(),
        )
        saveAllLocked(map)
    }

    private fun loadAllLocked(): Map<String, Record> {
        if (!stateFile.isFile) return emptyMap()
        return runCatching {
            val type = object : TypeToken<Map<String, Record>>() {}.type
            gson.fromJson<Map<String, Record>>(stateFile.readText(Charsets.UTF_8), type).orEmpty()
        }.getOrDefault(emptyMap())
    }

    private fun saveAllLocked(map: Map<String, Record>) {
        stateFile.parentFile?.mkdirs()
        val tmp = File(stateFile.parentFile, "${stateFile.name}.tmp")
        tmp.writeText(gson.toJson(map), Charsets.UTF_8)
        if (!tmp.renameTo(stateFile)) {
            if (stateFile.exists()) stateFile.delete()
            if (!tmp.renameTo(stateFile)) {
                tmp.copyTo(stateFile, overwrite = true)
                tmp.delete()
            }
        }
    }

    companion object {
        const val STATE_FILE_NAME = "cloud_aux_upload_hashes.json"

        fun defaultStateFile(filesDir: File): File = File(filesDir, STATE_FILE_NAME)
    }
}
