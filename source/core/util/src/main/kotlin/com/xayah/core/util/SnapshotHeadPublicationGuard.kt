package com.xayah.core.util

/** A pending small-head transaction is an extra recovery root, never a GC orphan. */
object SnapshotHeadPublicationGuard {
    const val RECOVERY_FILE_NAME = "databackup-head-recovery.json"

    fun recoveryPath(headPath: String): String {
        require(headPath.substringAfterLast('/') == FileSnapshotChainUtil.HEAD_FILE_NAME)
        val parent = headPath.substringBeforeLast('/', "")
        return if (parent.isEmpty()) RECOVERY_FILE_NAME else "$parent/$RECOVERY_FILE_NAME"
    }

    /** Probe the fixed path even when the backend's directory listing omits the record. */
    fun requireSettled(store: PackageMaintenanceReadStore, headPath: String) {
        val path = recoveryPath(headPath)
        val pending = store.openMetadata(path) ?: return
        pending.close()
        throw SnapshotStoreException("head发布恢复记录尚未清理：$path；先恢复/复核备份，维护整批中止、零删除")
    }
}
