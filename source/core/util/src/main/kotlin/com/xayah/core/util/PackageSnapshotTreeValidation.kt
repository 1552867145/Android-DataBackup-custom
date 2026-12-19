package com.xayah.core.util

import com.xayah.core.util.FileSnapshotChainUtil as Chain

/** Shared POSIX tree rules for package v1 backup and standalone v2 representations. */
object PackageSnapshotTreeValidation {
    const val MIN_MTIME_SECONDS = Long.MIN_VALUE / 1000L
    const val MAX_MTIME_SECONDS = Long.MAX_VALUE / 1000L
    private val contentHash = Regex("[a-f0-9]{64}")

    fun validate(entries: List<Chain.SnapshotEntry>, excludes: (String) -> Boolean = { false }) {
        // Ordered disk scans need a single sequential pass. Old unordered lists only copy references.
        val ordered = Chain.sortedEntriesByPath(entries)
        val pending = ArrayDeque<Chain.SnapshotEntry>()
        var previousPath: String? = null
        for (entry in ordered) {
            val path = entry.path
            require(Chain.isSafeRelativePath(path)) { "Invalid snapshot relative path: path=$path" }
            require(!excludes(path)) { "Excluded snapshot entry: path=$path type=${entry.type}" }
            require(previousPath != path) { "Duplicate snapshot entry: path=$path type=${entry.type}" }
            previousPath = path

            // Plain lexical order can put a-sibling between a and a/file. Keep a pending until
            // its entire a/ interval ends (a0), rather than discarding it at the first sibling.
            // Pending names form nested lexical prefix intervals, bounded by path length.
            while (pending.isNotEmpty()) {
                val prior = pending.last().path
                if (path.length > prior.length && path.startsWith(prior) && path[prior.length] <= '/') break
                pending.removeLast()
            }
            // The newest pending name may be a punctuation-prefix sibling (LOG before
            // LOG.old), not a path-segment ancestor. Search the retained prefix intervals
            // for the closest real ancestor without materializing another list or map.
            var ancestor: Chain.SnapshotEntry? = null
            for (index in pending.lastIndex downTo 0) {
                val prior = pending[index]
                if (path.length > prior.path.length && path.startsWith(prior.path) && path[prior.path.length] == '/') {
                    ancestor = prior
                    break
                }
            }
            require(ancestor?.type != Chain.EntryType.SYMLINK) {
                "Snapshot entry is below a symlink: path=$path ancestor=${ancestor?.path} target=${ancestor?.symlinkTarget}"
            }
            require(ancestor?.type != Chain.EntryType.FILE) {
                "Snapshot entry is below a file: path=$path ancestor=${ancestor?.path} actualType=${ancestor?.type} expected=DIR"
            }
            // Legacy manifests can omit directories. Those parents remain implicit:
            // validation neither invents metadata nor changes the manifest. Safe relative
            // paths and rejection of every explicit FILE/SYMLINK ancestor remain required.
            require(entry.mode in 0..0xfff) { "Invalid snapshot mode: path=$path actual=${entry.mode} expected=0..4095" }
            require(entry.size >= 0L) { "Invalid snapshot size: path=$path actual=${entry.size} expected=>=0" }
            // Keep real pre-epoch timestamps. Both representations must be convertible to milliseconds without overflow.
            require(entry.mtime in MIN_MTIME_SECONDS..MAX_MTIME_SECONDS) {
                "Invalid snapshot mtime seconds: path=$path actual=${entry.mtime} expected=$MIN_MTIME_SECONDS..$MAX_MTIME_SECONDS"
            }
            require(entry.mtimeNanos in -1L..999999999L) {
                "Invalid snapshot mtime nanoseconds: path=$path actual=${entry.mtimeNanos} expected=-1..999999999"
            }
            require(entry.dev >= -1L) { "Invalid snapshot device: path=$path actual=${entry.dev} expected=>=-1" }
            require(entry.inode >= -1L) { "Invalid snapshot inode: path=$path actual=${entry.inode} expected=>=-1" }
            when (entry.type) {
                Chain.EntryType.FILE -> {
                    require(entry.contentSha256?.let(contentHash::matches) == true) {
                        "Invalid FILE SHA256: path=$path actual=${entry.contentSha256} expected=64 lowercase hex characters"
                    }
                    require(entry.symlinkTarget == null) { "Invalid FILE target: path=$path actual=${entry.symlinkTarget} expected=null" }
                }
                Chain.EntryType.DIR -> {
                    require(entry.contentSha256 == null) { "Invalid DIR SHA256: path=$path actual=${entry.contentSha256} expected=null" }
                    require(entry.symlinkTarget == null) { "Invalid DIR target: path=$path actual=${entry.symlinkTarget} expected=null" }
                }
                Chain.EntryType.SYMLINK -> {
                    require(entry.contentSha256 == null) { "Invalid SYMLINK SHA256: path=$path actual=${entry.contentSha256} expected=null" }
                    val target = entry.symlinkTarget
                    require(!target.isNullOrEmpty() && '\u0000' !in target) {
                        "Invalid SYMLINK target: path=$path target=$target length=${target?.length} nulIndex=${target?.indexOf('\u0000')} expected=nonempty POSIX target without NUL"
                    }
                    // An absolute target is recorded verbatim. Creating the link does not write into its target.
                    // Only relative targets need lexical checks against escaping the snapshot tree.
                    if (!target.startsWith('/')) {
                        var depth = path.count { it == '/' }
                        for (part in target.split('/')) {
                            when (part) {
                                "", "." -> Unit
                                ".." -> {
                                    depth--
                                    require(depth >= 0) {
                                        "Relative SYMLINK escapes snapshot: path=$path target=$target component=$part actualDepth=$depth"
                                    }
                                }
                                else -> depth++
                            }
                        }
                    }
                }
            }
            pending.addLast(entry)
        }
    }
}
