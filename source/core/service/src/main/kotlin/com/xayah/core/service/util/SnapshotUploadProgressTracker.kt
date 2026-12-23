package com.xayah.core.service.util

/**
 * Tracks per-part upload progress for snapshot resume and fresh uploads,
 * emitting deduplicated status strings (e.g. "Resume 11/56", "Upload 3/56")
 * whenever part completion, unconfirmation, adaptive resplit, or md5 upload occurs.
 */
internal class SnapshotUploadProgressTracker(
    private val prefix: String,
    initialUploadedParts: Collection<String>,
    initialTotalParts: Int,
    private val onContentChanged: (String) -> Unit,
) {
    private val uploadedParts = initialUploadedParts.toMutableSet()
    private var totalParts = initialTotalParts.coerceAtLeast(0)
    private var md5Uploaded = false
    private var lastReported: String? = null

    fun currentContent(): String = when {
        totalParts <= 0 -> prefix
        md5Uploaded -> "$prefix ${uploadedParts.size.coerceAtMost(totalParts)}/$totalParts (md5)"
        else -> "$prefix ${uploadedParts.size.coerceAtMost(totalParts)}/$totalParts"
    }

    fun emitInitial() {
        emitIfChanged()
    }

    fun onPartUploaded(partName: String) {
        uploadedParts.add(partName)
        emitIfChanged()
    }

    fun onPartUnconfirmed(partName: String) {
        uploadedParts.remove(partName)
        emitIfChanged()
    }

    fun onAdaptiveResplit(oldPartName: String, newTotalParts: Int) {
        uploadedParts.remove(oldPartName)
        totalParts = newTotalParts.coerceAtLeast(0)
        emitIfChanged()
    }

    fun onMd5Uploaded() {
        md5Uploaded = true
        emitIfChanged()
    }

    private fun emitIfChanged() {
        val next = currentContent()
        if (next != lastReported) {
            lastReported = next
            onContentChanged(next)
        }
    }
}
