package com.xayah.core.service.util

import com.xayah.core.model.DataType
import com.xayah.core.util.FileSnapshotChainUtil as Chain
import com.xayah.core.util.PackageLogicalSnapshot as Logical
import com.xayah.core.util.TrashedFilePatterns

/** The scanner works under the package directory. Legacy tar works one level above it. */
internal data class PackagesSnapshotRules(val roots: List<String>, val patterns: List<String>) {
    fun exclusions(packageName: String) = roots.map { "$packageName/$it" } + patterns

    fun excludes(path: String): Boolean = path.substringBefore('/') in roots ||
        path.split('/').any { name -> patterns.any { name.startsWith(it.removeSuffix("*")) } }

    companion object {
        fun forType(type: DataType) = when (type) {
            DataType.PACKAGE_USER, DataType.PACKAGE_USER_DE ->
                PackagesSnapshotRules(listOf(".ota", "cache", "lib", "code_cache", "no_backup"), emptyList())
            DataType.PACKAGE_DATA, DataType.PACKAGE_OBB, DataType.PACKAGE_MEDIA ->
                PackagesSnapshotRules(listOf("cache"), listOf("Backup_*") + TrashedFilePatterns)
            else -> error("Unsupported package data: $type")
        }
    }
}

/** Paths in manifests and tar are relative to the package itself, never to /data/user/N. */
internal object PackageSnapshotPlan {
    fun validateTree(entries: List<Chain.SnapshotEntry>, rules: PackagesSnapshotRules) {
        val seen = HashSet<String>()
        val dirs = HashSet<String>()
        for (entry in entries.sortedBy { it.path }) {
            val path = entry.path
            require(Chain.isSafeRelativePath(path) && !rules.excludes(path) && seen.add(path)) { "Invalid snapshot path: $path" }
            require('/' !in path || path.substringBeforeLast('/') in dirs) { "Missing directory for $path" }
            require(entry.mode in 0..0xfff && entry.size >= 0 && entry.mtime <= Long.MAX_VALUE / 1000L)
            when (entry.type) {
                Chain.EntryType.DIR -> dirs.add(path)
                Chain.EntryType.FILE -> require(!entry.contentSha256.isNullOrEmpty())
                Chain.EntryType.SYMLINK -> {
                    val target = requireNotNull(entry.symlinkTarget)
                    require(target.isNotEmpty() && !target.startsWith('/') && '\u0000' !in target)
                    var depth = path.count { it == '/' }
                    for (part in target.split('/')) {
                        when (part) {
                            "", "." -> Unit
                            ".." -> require(--depth >= 0) { "Link escapes snapshot: $path" }
                            else -> depth++
                        }
                    }
                }
            }
        }
    }

    fun validate(manifest: Chain.SnapshotManifest, type: DataType, packageName: String) {
        require(manifest.dataType == type.type && manifest.archivePrefix == packageName) { "Snapshot package/type mismatch" }
        val rules = PackagesSnapshotRules.forType(type)
        require(manifest.exclusionList == rules.exclusions(packageName)) { "Snapshot filters mismatch" }
        validateTree(manifest.entries, rules)
    }

    fun validate(manifest: Logical.Manifest, type: DataType, packageName: String) {
        Logical.validate(manifest)
        require(manifest.dataType == type.type && manifest.archivePrefix == packageName) { "Snapshot package/type mismatch" }
        val rules = PackagesSnapshotRules.forType(type)
        require(manifest.exclusionList == rules.exclusions(packageName)) { "Snapshot filters mismatch" }
        validateTree(manifest.entries, rules)
    }

    data class LogicalPlan(
        val files: List<Chain.SnapshotEntry>,
        val moves: List<Chain.SnapshotMove>,
        val tombstones: List<String>,
        val unchanged: Boolean,
    )

    /** A v2 transition only packs changed file bytes; its old object references remain immutable. */
    fun createLogical(previous: Logical.Manifest, current: List<Chain.SnapshotEntry>, type: DataType, packageName: String): LogicalPlan {
        validate(previous, type, packageName)
        validateTree(current, PackagesSnapshotRules.forType(type))
        val diff = Chain.diff(previous.entries, current)
        val old = previous.entries.associateBy { it.path }
        return LogicalPlan(
            diff.packedEntries.filter { it.type == Chain.EntryType.FILE },
            diff.moves.filter { old.getValue(it.from).type == Chain.EntryType.FILE },
            (diff.tombstones + diff.moves.filter { old.getValue(it.from).type != Chain.EntryType.FILE }.map { it.from }).distinct().sorted(),
            diff.unchangedPaths.size == current.size && current.size == old.size && current.none {
                it.type == Chain.EntryType.FILE && (old[it.path]?.dev != it.dev || old[it.path]?.inode != it.inode || old[it.path]?.mtimeNanos != it.mtimeNanos)
            },
        )
    }

    /** Directories and links are completely described by the manifest. Only file bytes need a tar member. */
    data class Plan(
        val parent: Chain.SnapshotManifest?,
        val files: List<Chain.SnapshotEntry>,
        val moves: List<Chain.SnapshotMove>,
        val tombstones: List<String>,
        val unchanged: Boolean,
    ) {
        fun manifest(
            id: String, type: DataType, packageName: String, compression: String,
            entries: List<Chain.SnapshotEntry>, archive: Chain.SnapshotObject?,
        ): Chain.SnapshotManifest {
            check(!unchanged)
            check((parent == null || files.isNotEmpty()) == (archive != null))
            val steps = if (parent == null) emptyList() else parent.deltaSteps +
                Chain.DeltaStep(parent.deltaSteps.size + 1, archive, tombstones, moves)
            return Chain.SnapshotManifest(
                snapshotId = id, dataType = type.type, createdAt = System.currentTimeMillis(),
                parentSnapshotId = parent?.snapshotId, archivePrefix = packageName, compressionType = compression,
                exclusionList = PackagesSnapshotRules.forType(type).exclusions(packageName),
                ancestorIds = when {
                    parent == null -> emptyList()
                    parent.ancestorIds != null -> parent.ancestorIds.orEmpty() + parent.snapshotId
                    parent.parentSnapshotId == null -> listOf(parent.snapshotId)
                    else -> null
                },
                base = parent?.base ?: requireNotNull(archive), deltaSteps = steps, entries = entries,
            )
        }
    }

    fun create(
        previous: Chain.SnapshotManifest?, current: List<Chain.SnapshotEntry>,
        type: DataType, packageName: String, compression: String,
    ): Plan {
        validateTree(current, PackagesSnapshotRules.forType(type))
        if (previous != null) validate(previous, type, packageName)
        if (previous == null || previous.compressionType != compression) {
            return Plan(null, current.filter { it.type == Chain.EntryType.FILE }, emptyList(), emptyList(), false)
        }
        val diff = Chain.diff(previous.entries, current)
        val old = previous.entries.associateBy { it.path }
        // A directory rename also emits moves for its children. Replay leaf moves once, then
        // discard obsolete directories. This also handles a child deleted during a rename.
        val moves = diff.moves.filter { old.getValue(it.from).type == Chain.EntryType.FILE }
        val removed = diff.tombstones + diff.moves.filter { old.getValue(it.from).type != Chain.EntryType.FILE }.map { it.from }
        return Plan(
            previous, diff.packedEntries.filter { it.type == Chain.EntryType.FILE },
            moves, removed.distinct().sorted(), diff.unchangedPaths.size == current.size && current.size == old.size &&
                current.none { it.type == Chain.EntryType.FILE &&
                    (old[it.path]?.dev != it.dev || old[it.path]?.inode != it.inode || old[it.path]?.mtimeNanos != it.mtimeNanos) },
        )
    }
}
