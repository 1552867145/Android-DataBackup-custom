package com.xayah.core.util

/** Bounded source re-hashing: exact changed paths plus existing siblings from the same DB family. */
object SnapshotRetryRules {
    private val sqliteSuffixes = listOf("-wal", "-shm", "-journal")

    fun expandChangedPaths(changedPaths: Collection<String>, knownPaths: Iterable<String>): Set<String> {
        if (changedPaths.isEmpty()) return emptySet()
        val changed = changedPaths.toCollection(linkedSetOf())
        data class Family(val path: String, val names: List<String>, val recognizable: Boolean)
        val families = ArrayList<Family>(changed.size)
        val candidates = hashSetOf<String>()
        for (path in changedPaths) {
            require(FileSnapshotChainUtil.isSafeRelativePath(path)) { "Invalid changed snapshot path: path=$path" }
            val parent = path.substringBeforeLast('/', "")
            val name = path.substringAfterLast('/')
            val withoutJournal = sqliteSuffixes.firstOrNull { name.endsWith(it) }?.let { name.removeSuffix(it) } ?: name
            val base = withoutJournal.removeSuffix(".ini")
            fun sibling(file: String) = if (parent.isEmpty()) file else "$parent/$file"
            val family = buildSet {
                add(base)
                add("$base.ini")
                for (suffix in sqliteSuffixes) {
                    add(base + suffix)
                    add("$base.ini$suffix")
                }
            }.map(::sibling)
            // A plain filename is treated as a DB only when a matching sidecar actually exists.
            families += Family(path, family, name.endsWith(".db") || name.endsWith(".ini") || name != withoutJournal)
            candidates.addAll(family)
        }
        // The full tree may live on disk. Retain only names in changed DB families, not every file path.
        val known = hashSetOf<String>()
        for (path in knownPaths) if (path in candidates) known += path
        for (family in families) {
            if (family.recognizable || family.names.any { it != family.path && it in known }) {
                changed.addAll(family.names.filter { it in known })
            }
        }
        return changed
    }
}
