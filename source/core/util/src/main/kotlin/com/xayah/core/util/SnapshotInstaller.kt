package com.xayah.core.util

import java.io.File

/** Publish a checked tree on the same filesystem, retaining Android's package directory inode. */
object SnapshotInstaller {
    class Pending internal constructor(
        private val undo: List<Pair<File, File>>,
        private val rename: (File, File) -> Unit,
        private val old: File,
    ) {
        fun rollback() {
            for ((from, to) in undo.asReversed()) {
                try {
                    rename(from, to)
                } catch (rollback: Throwable) {
                    throw IllegalStateException("Rollback incomplete. Originals retained at $old", rollback)
                }
            }
        }
    }

    fun publish(
        tree: File, target: File, old: File, clean: Boolean, protectedNames: Set<String>,
        isDirectory: (File) -> Boolean,
        rename: (File, File) -> Unit = { from, to -> check(from.renameTo(to)) { "Rename failed: $from" } },
    ): Pending {
        val undo = mutableListOf<Pair<File, File>>()
        fun move(from: File, to: File) {
            rename(from, to)
            undo.add(to to from)
        }
        fun merge(source: File, destination: File) {
            val before = checkNotNull(destination.listFiles()) { "Cannot list snapshot install destination: path=$destination" }.associateBy { it.name }
            val after = checkNotNull(source.listFiles()) { "Cannot list snapshot install source: path=$source" }.associateBy { it.name }
            if (destination == target) require(after.keys.none { it in protectedNames }) {
                "Snapshot contains protected root entries: path=$source actual=${after.keys.intersect(protectedNames)}"
            }
            for ((name, existing) in before) {
                if (destination == target && name in protectedNames) continue
                val replacement = after[name]
                if (replacement == null && !clean) continue
                if (!clean && replacement != null && isDirectory(existing) && isDirectory(replacement)) {
                    merge(replacement, existing)
                } else {
                    move(existing, File(old, undo.size.toString()))
                    if (replacement != null) move(replacement, existing)
                }
            }
            after.filterKeys { it !in before }.forEach { (name, file) -> move(file, File(destination, name)) }
        }
        val pending = Pending(undo, rename, old)
        try {
            merge(tree, target)
            return pending
        } catch (failure: Throwable) {
            pending.rollback()
            throw failure
        }
    }
}
