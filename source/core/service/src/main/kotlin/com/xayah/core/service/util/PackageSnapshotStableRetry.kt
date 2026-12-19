package com.xayah.core.service.util

import com.xayah.core.util.FileSnapshotChainUtil as Chain
import com.xayah.core.util.SnapshotRetryRules
import java.io.IOException

/** Establish one immutable archive/manifest state before the first remote mutation. */
object PackageSnapshotStableRetry {
    const val MAX_RETRIES = 3

    data class Attempt<T>(
        val value: T?,
        val changedPaths: Set<String> = emptySet(),
        val packingFailure: Exception? = null,
    )
    data class Result<T>(val entries: List<Chain.SnapshotEntry>, val value: T, val retries: Int)
    data class RetryEvent(
        val retry: Int, val limit: Int, val changedPaths: Set<String>,
        val forcedHashPaths: Set<String>, val reason: String, val attempt: Int, val exhausted: Boolean,
        val changedFilePaths: Set<String>,
    )

    suspend fun <T> prepare(
        initial: List<Chain.SnapshotEntry>,
        maxRetries: Int = MAX_RETRIES,
        attempt: suspend (List<Chain.SnapshotEntry>, Int) -> Attempt<T>,
        rescan: suspend (List<Chain.SnapshotEntry>, Set<String>) -> List<Chain.SnapshotEntry>,
        onRetry: suspend (RetryEvent) -> Unit = {},
    ): Result<T> {
        require(maxRetries in 0..MAX_RETRIES) { "Invalid snapshot retries: actual=$maxRetries expected=0..$MAX_RETRIES" }
        var entries = initial
        for (round in 0..maxRetries) {
            val packed = attempt(entries, round)
            val forced = SnapshotRetryRules.expandChangedPaths(packed.changedPaths, paths(entries))
            // All names and metadata are listed again; only changed files (and database siblings)
            // lose their prior hash index. A 60 GB unchanged tree is never rehashed for a small retry.
            var refreshed = rescan(entries, forced)
            val changed = linkedSetOf<String>().apply {
                addAll(packed.changedPaths)
                addAll(changedPaths(entries, refreshed))
            }
            val related = SnapshotRetryRules.expandChangedPaths(changed, paths(entries, refreshed))
            if (related.any { it !in forced }) {
                // Metadata changes discovered after tar may belong to a DB/wal/shm family too.
                // Rehash that family together before selecting the next immutable archive state.
                refreshed = rescan(refreshed, related)
                changed.addAll(changedPaths(entries, refreshed))
            }
            if (changed.isEmpty()) {
                packed.packingFailure?.let { throw it }
                return Result(refreshed, requireNotNull(packed.value) {
                    "Snapshot attempt produced no archive/plan without reporting changed paths: round=$round"
                }, round)
            }
            val filePaths = hashSetOf<String>()
            for (tree in arrayOf(entries, refreshed)) {
                for (entry in tree) {
                    if (entry.type == Chain.EntryType.FILE && entry.path in changed) filePaths += entry.path
                }
            }
            onRetry(RetryEvent(minOf(round + 1, maxRetries), maxRetries, changed, related,
                if (packed.changedPaths.isNotEmpty()) "archive-content-changed" else "source-metadata-changed",
                round + 1, round == maxRetries, changed.filterTo(linkedSetOf()) { it in filePaths }))
            if (round == maxRetries) {
                throw IOException("Snapshot files kept changing after $maxRetries retries (${round + 1} attempts): " +
                    "changedEntries=${changed.size} paths=${changed.sorted()}" +
                    (packed.packingFailure?.let { " packingError=${it.message}" } ?: ""))
            }
            entries = refreshed
        }
        error("Unreachable snapshot retry state")
    }

    fun changedPaths(before: List<Chain.SnapshotEntry>, after: List<Chain.SnapshotEntry>): Set<String> {
        val old = Chain.sortedEntriesByPath(before).iterator()
        val current = Chain.sortedEntriesByPath(after).iterator()
        var a = old.nextOrNull()
        var b = current.nextOrNull()
        val changed = linkedSetOf<String>()
        while (a != null || b != null) {
            when {
                a == null -> { changed += requireNotNull(b).path; b = current.nextOrNull() }
                b == null -> { changed += a.path; a = old.nextOrNull() }
                a.path < b.path -> { changed += a.path; a = old.nextOrNull() }
                a.path > b.path -> { changed += b.path; b = current.nextOrNull() }
                else -> {
                    if (a != b) changed += a.path
                    a = old.nextOrNull()
                    b = current.nextOrNull()
                }
            }
        }
        return changed
    }

    private fun paths(vararg trees: List<Chain.SnapshotEntry>): Iterable<String> = sequence {
        for (tree in trees) for (entry in tree) yield(entry.path)
    }.asIterable()

    private fun Iterator<Chain.SnapshotEntry>.nextOrNull(): Chain.SnapshotEntry? = if (hasNext()) next() else null
}
