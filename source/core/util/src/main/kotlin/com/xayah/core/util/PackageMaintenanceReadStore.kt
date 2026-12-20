package com.xayah.core.util

import java.io.InputStream

/** packages maintenance only. No archive reads, uploads, moves or deletion capabilities. */
interface PackageMaintenanceReadStore {
    /** Direct children. Only a confirmed 404 may return null. Refresh is requested, not assumed effective. */
    fun listDirectory(path: String, refresh: Boolean): List<SnapshotRemoteStore.RemoteEntry>?

    /** Only manifests, heads and maintenance/version metadata; implementations must reject object paths. */
    fun openMetadata(path: String): InputStream?
}

/**
 * Backend-agnostic read-only [PackageMaintenanceReadStore] backed by any [SnapshotRemoteStore].
 * Used by default for unknown backends so maintenance preview and restore-guard work without
 * coupling to WebDAV, while never exposing any deletion or mutation capability.
 */
class SnapshotRemoteStoreMaintenanceReader(
    private val store: SnapshotRemoteStore,
    remoteRoot: String,
) : PackageMaintenanceReadStore {
    private val normalizedRoot = remoteRoot.trimEnd('/')

    override fun listDirectory(path: String, refresh: Boolean): List<SnapshotRemoteStore.RemoteEntry>? {
        val normalized = normalize(path)
        return store.listEntriesStrict(normalized)
    }

    override fun openMetadata(path: String): InputStream? {
        val normalized = normalize(path)
        require(!isObjectPath(normalized)) { "Maintenance reader refuses object path: $normalized" }
        return store.openInputStreamStrict(normalized)
    }

    private fun normalize(path: String): String {
        val clean = path.trimEnd('/')
        if (normalizedRoot.isNotEmpty()) {
            require(clean == normalizedRoot || clean.startsWith("$normalizedRoot/")) {
                "Maintenance path escapes remote root: $clean"
            }
        }
        return clean
    }

    private fun isObjectPath(path: String): Boolean {
        val segments = path.split('/').filter { it.isNotEmpty() }
        return segments.any { it == "objects" }
    }
}
