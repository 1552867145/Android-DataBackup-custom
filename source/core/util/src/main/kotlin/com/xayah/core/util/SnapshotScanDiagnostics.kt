package com.xayah.core.util

/** A small independently readable status, retained by the client if the scan process dies. */
data class SnapshotScanDiagnostics(
    val scanId: String = "", val root: String = "", val phase: String = "", val lastPath: String = "",
    val visitedEntries: Long = 0, val emittedEntries: Long = 0, val hashedBytes: Long = 0,
    val reusedFiles: Long = 0, val skippedSpecialFiles: Long = 0, val outputBytes: Long = 0,
    val heapUsedBytes: Long = 0, val heapMaxBytes: Long = 0, val peakHeapBytes: Long = 0,
    val rssBytes: Long = 0, val peakRssBytes: Long = 0, val nativeHeapBytes: Long = 0,
    val elapsedMs: Long = 0, val pid: Int = 0, val updatedAt: Long = 0, val error: String? = null,
)
