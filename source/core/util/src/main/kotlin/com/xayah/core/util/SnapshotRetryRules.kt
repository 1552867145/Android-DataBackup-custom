package com.xayah.core.util

/** Bounded source re-hashing: exact changed paths plus existing siblings from the same DB family. */
object SnapshotRetryRules {
    private val sqliteSuffixes = listOf("-wal", "-shm", "-journal")

    fun expandChangedPaths(changedPaths: Collection<String>, knownPaths: Collection<String>): Set<String> {
        val changed = changedPaths.toCollection(linkedSetOf())
        val known = knownPaths.toHashSet()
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
            val recognizable = name.endsWith(".db") || name.endsWith(".ini") || name != withoutJournal ||
                family.any { it != path && it in known }
            if (recognizable) changed.addAll(family.filter { it in known })
        }
        return changed
    }
}
