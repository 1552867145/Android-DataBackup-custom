package com.xayah.core.util

import com.xayah.core.util.FileSnapshotChainUtil as Chain

/** Independent java -Xmx64m probe; it measures this validator, not Android backup RSS. */
object SnapshotTreeValidationLowHeapProbe {
    @JvmStatic fun main(args: Array<String>) {
        val runtime = Runtime.getRuntime()
        val hash = "a".repeat(64)
        var decoded = 0L
        var sampledPeakHeap = 0L
        val entries = object : AbstractList<Chain.SnapshotEntry>(), PathSortedSnapshotEntries {
            override val size = 500_001
            override fun get(index: Int): Chain.SnapshotEntry {
                decoded++
                if (decoded % 1000L == 0L) sampledPeakHeap = maxOf(sampledPeakHeap, runtime.totalMemory() - runtime.freeMemory())
                if (index == 0) return Chain.SnapshotEntry("root", Chain.EntryType.DIR, mode = 448)
                val suffix = if (index % 2 == 0) ".old" else ""
                val path = "root/" + ((index - 1) / 2).toString().padStart(7, '0') + suffix
                return Chain.SnapshotEntry(path, Chain.EntryType.FILE, mode = 384, contentSha256 = hash)
            }
        }
        repeat(3) { PackageSnapshotTreeValidation.validate(entries) }
        check(decoded == entries.size.toLong() * 3)
        println("PASS rounds=3 entriesPerRound=${entries.size} decoded=$decoded maxHeapBytes=${runtime.maxMemory()} sampledPeakHeapBytes=$sampledPeakHeap")
    }
}
