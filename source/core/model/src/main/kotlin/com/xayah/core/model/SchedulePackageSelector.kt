package com.xayah.core.model

/**
 * Helper for matching and normalizing scheduled backup app selections.
 *
 * - An empty [selectedPackages] list means "all third-party apps" (legacy full-backup behavior).
 * - Non-empty entries may be either `"packageName"` (matches all users for that package) or
 *   `"packageName@userId"` (matches a specific Android user / dual-space profile, e.g. `0` or `999`).
 */
object SchedulePackageSelector {
    fun keyOf(packageName: String, userId: Int): String = "$packageName@$userId"

    fun matches(packageName: String, userId: Int, selectedPackages: Collection<String>): Boolean {
        if (selectedPackages.isEmpty()) return true
        return packageName in selectedPackages || keyOf(packageName, userId) in selectedPackages
    }

    fun normalize(selectedPackages: Collection<String>): List<String> =
        selectedPackages.asSequence()
            .map { it.trim() }
            .filter { it.isNotEmpty() }
            .distinct()
            .sorted()
            .toList()
}
