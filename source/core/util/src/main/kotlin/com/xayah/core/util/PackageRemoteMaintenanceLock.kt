package com.xayah.core.util

import com.google.gson.GsonBuilder
import com.google.gson.JsonObject
import java.io.IOException
import java.util.UUID

/**
 * Backend-agnostic remote lease lock for maintenance / GC / rebase (H17).
 * Stored at `$scope/maintenance/maintenance-lock.json` and updated via CAS (`replaceTextIfMatchStrict`).
 */
object PackageRemoteMaintenanceLock {
    const val LOCK_FILE_NAME = "maintenance-lock.json"
    const val DEFAULT_TTL_MILLIS = 15L * 60L * 1000L
    private val gson = GsonBuilder().disableHtmlEscaping().create()

    data class LockRecord(
        val schemaVersion: Int = 1,
        val lockId: String,
        val scope: String,
        val holder: String,
        val reason: String,
        val acquiredAt: Long,
        val expiresAt: Long,
    )

    class Lease internal constructor(
        private val store: SnapshotRemoteStore,
        val path: String,
        val record: LockRecord,
        private val clock: () -> Long,
    ) : AutoCloseable {
        @Volatile
        private var currentText: String = serialize(record)

        @Volatile
        private var closed: Boolean = false

        fun assertHeld() {
            check(!closed) { "远端维护锁已释放：$path" }
            val remote = store.readTextStrict(path)
                ?: throw IOException("远端维护锁已丢失：$path")
            val parsed = parse(remote)
            if (parsed.lockId != record.lockId) {
                throw IOException("远端维护锁已被其他持有者接管：${parsed.holder} (${parsed.reason})")
            }
            if (clock() >= parsed.expiresAt) {
                throw IOException("远端维护锁已过期：$path")
            }
        }

        fun renew(ttlMillis: Long = DEFAULT_TTL_MILLIS) {
            check(!closed) { "远端维护锁已释放：$path" }
            require(ttlMillis > 0) { "租约 TTL 必须大于 0" }
            val now = clock()
            val updated = record.copy(expiresAt = Math.addExact(now, ttlMillis))
            val nextText = serialize(updated)
            store.replaceTextIfMatchStrict(path, currentText, nextText)
            currentText = nextText
        }

        override fun close() {
            if (closed) return
            closed = true
            runCatching {
                val remote = store.readTextStrict(path) ?: return
                val parsed = parse(remote)
                if (parsed.lockId == record.lockId) {
                    store.deleteFileStrict(path)
                }
            }
        }
    }

    fun acquire(
        store: SnapshotRemoteStore,
        scope: String,
        holder: String,
        reason: String,
        ttlMillis: Long = DEFAULT_TTL_MILLIS,
        clock: () -> Long = { System.currentTimeMillis() },
        lockId: String = UUID.randomUUID().toString(),
    ): Lease {
        require(scope.isNotBlank() && FileSnapshotChainUtil.isSafeRelativePath(scope.trim('/'))) { "无效锁作用域：$scope" }
        require(holder.isNotBlank()) { "锁持有者不能为空" }
        require(reason.isNotBlank()) { "锁原因不能为空" }
        require(ttlMillis > 0) { "租约 TTL 必须大于 0" }

        val normalizedScope = scope.trim('/')
        val maintenanceDir = "$normalizedScope/maintenance"
        val lockPath = "$maintenanceDir/$LOCK_FILE_NAME"
        val now = clock()
        val existingText = store.readTextStrict(lockPath)
        if (existingText != null) {
            val existing = parse(existingText)
            if (existing.expiresAt > now) {
                throw IOException(
                    "远端维护互斥锁被占用：holder=${existing.holder}, reason=${existing.reason}, expiresAt=${existing.expiresAt}"
                )
            }
        }
        val record = LockRecord(
            schemaVersion = 1,
            lockId = lockId,
            scope = normalizedScope,
            holder = holder.take(128),
            reason = reason.take(256),
            acquiredAt = now,
            expiresAt = Math.addExact(now, ttlMillis),
        )
        val serialized = serialize(record)
        store.mkdirsStrict(maintenanceDir)
        store.replaceTextIfMatchStrict(lockPath, existingText, serialized)
        return Lease(store, lockPath, record, clock)
    }

    fun serialize(record: LockRecord): String {
        val json = JsonObject().apply {
            addProperty("schemaVersion", record.schemaVersion)
            addProperty("lockId", record.lockId)
            addProperty("scope", record.scope)
            addProperty("holder", record.holder)
            addProperty("reason", record.reason)
            addProperty("acquiredAt", record.acquiredAt)
            addProperty("expiresAt", record.expiresAt)
        }
        return gson.toJson(json) + "\n"
    }

    fun parse(text: String): LockRecord {
        val json = PackageMaintenanceManifestReader.json(text.reader())
        val r = PackageMaintenanceManifestReader
        require(r.integer(json, "schemaVersion") == 1L) { "未知远端维护锁 schemaVersion" }
        return LockRecord(
            schemaVersion = 1,
            lockId = r.string(json, "lockId"),
            scope = r.string(json, "scope"),
            holder = r.string(json, "holder"),
            reason = r.string(json, "reason"),
            acquiredAt = r.integer(json, "acquiredAt"),
            expiresAt = r.integer(json, "expiresAt"),
        )
    }
}
