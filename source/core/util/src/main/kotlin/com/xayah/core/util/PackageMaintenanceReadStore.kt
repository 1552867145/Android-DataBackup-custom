package com.xayah.core.util

import java.io.InputStream

/** packages maintenance only. No archive reads, uploads, moves or deletion capabilities. */
interface PackageMaintenanceReadStore {
    /** Direct children. Only a confirmed 404 may return null. Refresh is requested, not assumed effective. */
    fun listDirectory(path: String, refresh: Boolean): List<SnapshotRemoteStore.RemoteEntry>?

    /** Only manifests, heads and maintenance/version metadata; implementations must reject object paths. */
    fun openMetadata(path: String): InputStream?
}
