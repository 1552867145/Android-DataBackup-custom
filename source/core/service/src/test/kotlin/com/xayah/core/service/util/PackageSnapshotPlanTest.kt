package com.xayah.core.service.util

import com.xayah.core.model.DataType
import com.xayah.core.util.FileSnapshotChainUtil as Chain
import com.xayah.core.util.PackageLogicalSnapshot as Logical
import org.junit.Assert.*
import org.junit.Test

class PackageSnapshotPlanTest {
    private val type = DataType.PACKAGE_USER
    private val pkg = "org.example"
    private val base = Chain.SnapshotObject("base", "user.tar", "1".repeat(32), 1024,
        listOf(Chain.ObjectPart("user.tar", 1024)))
    private fun file(name: String, inode: Long, hash: String = "a") = Chain.SnapshotEntry(
        name, Chain.EntryType.FILE, 2, mode = 420, contentSha256 = hash.repeat(64), inode = inode, dev = 3)
    private fun dir(name: String, inode: Long) = Chain.SnapshotEntry(name, Chain.EntryType.DIR, inode = inode, dev = 3)
    private fun start(entries: List<Chain.SnapshotEntry>) =
        PackageSnapshotPlan.create(null, entries, type, pkg, "TAR").manifest("one", type, pkg, "TAR", entries, base)

    @Test fun emptyBaseAndAddedEmptyDirectory() {
        val first = start(emptyList())
        assertEquals(first, Chain.parseManifest(Chain.serializeManifest(first)))
        val entries = listOf(dir("empty", 1))
        val plan = PackageSnapshotPlan.create(first, entries, type, pkg, "TAR")
        val next = plan.manifest("two", type, pkg, "TAR", entries, null)
        assertNull(next.deltaSteps.single().`object`)
        assertEquals(entries, next.entries)
    }

    @Test fun sameSizeEditAndMetadataOnlyAndRename() {
        val before = listOf(file("a", 1), file("b", 2), file("c", 3), file("z", 4))
        val after = listOf(file("a", 1, "c"), file("b", 2).copy(mode = 384), file("d", 3))
        val first = start(before)
        val plan = PackageSnapshotPlan.create(first, after, type, pkg, "TAR")
        assertEquals(listOf("a"), plan.files.map { it.path })
        assertEquals(listOf(Chain.SnapshotMove("c", "d")), plan.moves)
        assertEquals(listOf("z"), plan.tombstones)
        val next = plan.manifest("two", type, pkg, "TAR", after, base.copy(objectId = "delta"))
        assertEquals(first.base, next.base)
        assertEquals("one", next.parentSnapshotId)
        assertEquals(next, Chain.parseManifest(Chain.serializeManifest(next)))
        assertTrue(PackageSnapshotPlan.create(next, after, type, pkg, "TAR").unchanged)
    }

    @Test fun renamedDirectoryDoesNotDoubleMoveChildren() {
        val first = start(listOf(dir("old", 1), file("old/keep", 2), file("old/drop", 3)))
        val after = listOf(dir("new", 1), file("new/keep", 2))
        val plan = PackageSnapshotPlan.create(first, after, type, pkg, "TAR")
        assertEquals(listOf(Chain.SnapshotMove("old/keep", "new/keep")), plan.moves)
        assertTrue(plan.files.isEmpty())
        assertTrue("old" in plan.tombstones)
    }

    @Test fun identicalContentOnNewInodeRefreshesManifestWithoutUploading() {
        val old = start(listOf(file("a", 1)))
        val entries = listOf(file("a", 2))
        val plan = PackageSnapshotPlan.create(old, entries, type, pkg, "TAR")
        assertFalse(plan.unchanged)
        assertTrue(plan.files.isEmpty())
        val refreshed = plan.manifest("two", type, pkg, "TAR", entries, null)
        assertTrue(PackageSnapshotPlan.create(refreshed, entries, type, pkg, "TAR").unchanged)
    }

    @Test fun compressionSwitchStartsNewChain() {
        val entries = listOf(file("a", 1))
        val plan = PackageSnapshotPlan.create(start(entries), entries, type, pkg, "ZSTD")
        assertNull(plan.parent)
        assertEquals(entries, plan.files)
    }

    @Test fun firstBaseFileSelectionKeepsLazySourceRecordsAndMetadataOrder() {
        var decoded = 0
        val source = object : AbstractList<Chain.SnapshotEntry>() {
            override val size = 30
            override fun get(index: Int): Chain.SnapshotEntry {
                decoded++
                val name = "entry-${index.toString().padStart(4, '0')}"
                return if (index % 3 == 0) dir(name, index.toLong()) else file(name, index.toLong())
            }
        }
        val plan = PackageSnapshotPlan.create(null, source, type, pkg, "TAR")
        assertEquals(20, plan.files.size)
        val beforeRead = decoded
        assertEquals("entry-0001", plan.files[0].path)
        assertEquals(beforeRead + 1, decoded)
        assertEquals(source.filter { it.type == Chain.EntryType.FILE }, plan.files.toList())
        assertSame(source, plan.manifest("one", type, pkg, "TAR", source, base).entries)
    }

    @Test fun absoluteSymlinksPassV1BackupAndLogicalConversionWithOriginalTargets() {
        val entries = listOf(file("f", 1).copy(mtime = -123456789), dir("empty", 2).copy(mtime = -1),
            Chain.SnapshotEntry("absolute", Chain.EntryType.SYMLINK, mode = 511,
                symlinkTarget = "/data/app/com.tencent.mm/base.apk"),
            Chain.SnapshotEntry("dangling", Chain.EntryType.SYMLINK, mode = 511, symlinkTarget = "/does/not/exist"))
        val first = start(entries)
        PackageSnapshotPlan.validate(first, type, pkg)
        assertEquals(first.copy(entries = entries.sortedBy { it.path }), Chain.parseManifest(Chain.serializeManifest(first)))
        val built = Logical.flatten(first, "absolute-links") { null }
        PackageSnapshotPlan.validate(built.manifest, type, pkg)
        assertEquals(entries.sortedBy { it.path }, built.manifest.entries)
        assertEquals(built.manifest, Logical.parseManifest(Logical.serializeManifest(built.manifest)))
        assertTrue(PackageSnapshotPlan.createLogical(built.manifest, entries, type, pkg).unchanged)
    }

    @Test fun v1AndV2RejectSymlinkDescendantsWithSameDiagnostic() {
        val entries = listOf(Chain.SnapshotEntry("jump", Chain.EntryType.SYMLINK, symlinkTarget = "/outside"),
            dir("jump/dir", 1), file("jump/dir/f", 2))
        val v1Error = runCatching { start(entries) }.exceptionOrNull()!!
        val valid = Logical.flatten(start(listOf(file("safe", 1))), "safe") { null }
        val v2Error = runCatching { PackageSnapshotPlan.createLogical(valid.manifest, entries, type, pkg) }.exceptionOrNull()!!
        assertEquals(v1Error.message, v2Error.message)
        assertTrue(v1Error.message.orEmpty().contains("ancestor=jump"))
    }

    @Test fun legacyV1AndV2AcceptImplicitDirectoriesAndPunctuationSiblingsWithoutInventingMetadata() {
        for (entries in listOf(
            listOf(dir("a", 1), file("a/LOG", 2), file("a/LOG.old", 3)),
            listOf(dir("a", 1), file("a/LOG", 2), dir("a/LOG.old", 3), file("a/LOG.old/file", 4)),
            listOf(file("missing/deep/file", 1)),
            listOf(dir("a", 1), file("a/missing/file", 2)),
        )) {
            val first = start(entries)
            PackageSnapshotPlan.validate(first, type, pkg)
            val roundTrip = requireNotNull(Chain.parseManifest(Chain.serializeManifest(first)))
            PackageSnapshotPlan.validate(roundTrip, type, pkg)
            assertEquals(entries.sortedBy { it.path }, roundTrip.entries)
            assertTrue(PackageSnapshotPlan.create(roundTrip, entries, type, pkg, "TAR").unchanged)
            val built = Logical.flatten(roundTrip, "legacy-directories") { null }
            PackageSnapshotPlan.validate(built.manifest, type, pkg)
            assertEquals(entries.sortedBy { it.path }, built.manifest.entries)
            val logical = requireNotNull(Logical.parseManifest(Logical.serializeManifest(built.manifest)))
            assertEquals(built.manifest, logical)
            assertTrue(PackageSnapshotPlan.createLogical(logical, entries, type, pkg).unchanged)
        }
    }

    @Test fun missingIntermediateDirectoryNeverPermitsFileOrSymlinkAncestorInV1OrV2() {
        val valid = Logical.flatten(start(listOf(file("safe", 1))), "safe") { null }
        for (ancestor in listOf(file("a", 1),
            Chain.SnapshotEntry("a", Chain.EntryType.SYMLINK, symlinkTarget = "/outside"))) {
            val entries = listOf(ancestor, file("a-safe", 2), file("a/missing/file", 3))
            val v1 = runCatching { start(entries) }.exceptionOrNull()!!
            val v2 = runCatching { PackageSnapshotPlan.createLogical(valid.manifest, entries, type, pkg) }.exceptionOrNull()!!
            assertEquals(v1.message, v2.message)
            assertTrue(v1.message.orEmpty().contains("ancestor=a"))
        }
    }

    @Test fun unsafeOrUnrelatedTreesFailClosed() {
        val link = Chain.SnapshotEntry("link", Chain.EntryType.SYMLINK, symlinkTarget = "data")
        for (bad in listOf(listOf(file("../outside", 1)), listOf(file("cache", 1)),
            listOf(link, file("link/file", 2)), listOf(link.copy(symlinkTarget = "../outside")),
            listOf(file("x", 1), file("x", 2)))) {
            assertTrue(runCatching { start(bad) }.isFailure)
        }
        assertTrue(runCatching { PackageSnapshotPlan.validate(start(emptyList()), type, "another") }.isFailure)
        assertTrue(runCatching { PackageSnapshotPlan.validate(start(emptyList()), DataType.PACKAGE_DATA, pkg) }.isFailure)
    }

    @Test fun packageAndUserNamespacesAndFilters() {
        assertEquals("/remote/.databackup/packages/org.example/10", Chain.packagesRoot("/remote/", pkg, 10))
        assertTrue(runCatching { Chain.packagesRoot("/remote", "../", 10) }.isFailure)
        val external = PackagesSnapshotRules.forType(DataType.PACKAGE_DATA)
        assertTrue(external.excludes("files/Backup_1/item"))
        assertTrue(external.excludes("files/.pending-123"))
        assertFalse(external.excludes("files/cache/valid"))
        assertFalse(external.excludes("lib/valid"))
        assertTrue(PackagesSnapshotRules.forType(type).excludes("lib"))
    }

    @Test fun replayCombinesRenamesEditsAndTombstones() = kotlinx.coroutines.runBlocking {
        val first = start(listOf(file("a", 1), file("b", 2), file("c", 3), file("d", 4)))
        val middle = listOf(file("a", 1, "b"), file("c", 3), file("e", 2))
        val second = PackageSnapshotPlan.create(first, middle, type, pkg, "TAR")
            .manifest("two", type, pkg, "TAR", middle, base.copy(objectId = "extra"))
        val latest = listOf(file("c", 3), file("f", 2), file("g", 1, "b"))
        val third = PackageSnapshotPlan.create(second, latest, type, pkg, "TAR")
            .manifest("three", type, pkg, "TAR", latest, null)
        val manifests = listOf(first, second).associateBy { it.snapshotId }
        val mapped = mutableMapOf<String, String>()
        PackageSnapshotReplay.replay(third, type, pkg, manifests::get) { obj, members ->
            members.forEach { member ->
                member.destination?.let { mapped[it] = "${obj.objectId}/${member.path}" }
            }
        }
        assertEquals(mapOf("f" to "base/b", "g" to "extra/a", "c" to "base/c"), mapped)
    }

    @Test fun refusesInconsistentDeltaOrMissingParent() = kotlinx.coroutines.runBlocking {
        val first = start(listOf(file("a", 1)))
        val second = PackageSnapshotPlan.create(first, emptyList(), type, pkg, "TAR")
            .manifest("two", type, pkg, "TAR", emptyList(), null)
        val corrupt = second.copy(deltaSteps = listOf(Chain.DeltaStep(1)))
        assertTrue(runCatching {
            PackageSnapshotReplay.replay(corrupt, type, pkg, { first }) { _, _ -> }
        }.isFailure)
        assertTrue(runCatching {
            PackageSnapshotReplay.replay(second, type, pkg, { null }) { _, _ -> }
        }.isFailure)
    }

    @Test fun logicalReplayMatchesLegacyAndKeepsEveryOriginalMember() = kotlinx.coroutines.runBlocking {
        val first = start(listOf(file("a", 1), file("b", 2), file("c", 3), file("d", 4)))
        val entries = listOf(file("a", 1, "b"), file("c", 3).copy(mode = 384, uid = 101, gid = 102), file("e", 2),
            dir("empty", 5), Chain.SnapshotEntry("link", Chain.EntryType.SYMLINK, mode = 511, symlinkTarget = "e"))
        val second = PackageSnapshotPlan.create(first, entries, type, pkg, "TAR")
            .manifest("two", type, pkg, "TAR", entries, base.copy(objectId = "extra"))
        val build = Logical.flatten(second, "rebased") { if (it == first.snapshotId) first else null }
        val legacy = mutableMapOf<String, String>()
        val logical = mutableMapOf<String, String>()
        val memberCounts = mutableMapOf<String, Int>()
        PackageSnapshotReplay.replay(second, type, pkg, { first }) { obj, members ->
            members.forEach { it.destination?.let { dst -> legacy[dst] = "${obj.objectId}/${it.path}" } }
        }
        PackageSnapshotReplay.replay(build.manifest, type, pkg, { build.memberCatalogs[it.objectId] }) { obj, members ->
            memberCounts[obj.objectId] = members.size
            members.forEach { it.destination?.let { dst -> logical[dst] = "${obj.objectId}/${it.path}" } }
        }
        assertEquals(legacy, logical)
        assertEquals(mapOf("base" to 4, "extra" to 1), memberCounts)
        assertEquals(entries, build.manifest.entries)
        val filtered = mutableSetOf<String>()
        PackageSnapshotReplay.replay(build.manifest, type, pkg, { build.memberCatalogs[it.objectId] }, { it != "e" }) { _, members ->
            members.mapNotNullTo(filtered) { it.destination }
        }
        assertEquals(setOf("a", "c"), filtered)
    }

    @Test fun logicalReplayRejectsMissingOrCorruptCatalogBeforeAnyObjectRead() = kotlinx.coroutines.runBlocking {
        val build = Logical.flatten(start(listOf(file("a", 1))), "rebased") { null }
        var reads = 0
        assertTrue(runCatching {
            PackageSnapshotReplay.replay(build.manifest, type, pkg, { null }) { _, _ -> reads++ }
        }.isFailure)
        val catalog = build.memberCatalogs.getValue("base")
        assertTrue(runCatching {
            PackageSnapshotReplay.replay(build.manifest, type, pkg, {
                catalog.copy(members = catalog.members.map { member -> member.copy(sha256 = "b".repeat(64)) })
            }) { _, _ -> reads++ }
        }.isFailure)
        assertEquals(0, reads)
    }

    @Test fun logicalDailyTransitionReusesRenamedContentAndRefreshesMetadata() {
        val first = start(listOf(file("a", 1), file("b", 2), file("gone", 3)))
        val build = Logical.flatten(first, "rebased") { null }
        val after = listOf(file("a", 1).copy(mode = 384, uid = 77, gid = 78), file("renamed", 2), dir("empty", 4),
            Chain.SnapshotEntry("link", Chain.EntryType.SYMLINK, mode = 511, symlinkTarget = "renamed"))
        val plan = PackageSnapshotPlan.createLogical(build.manifest, after, type, pkg)
        assertTrue(plan.files.isEmpty())
        assertFalse(plan.unchanged)
        assertEquals(listOf(Chain.SnapshotMove("b", "renamed")), plan.moves)
        assertEquals(listOf("gone"), plan.tombstones)
        val next = Logical.advance(build.manifest, after, "two", "next", first.createdAt + 1, null, null)
        assertTrue(next.memberCatalogs.isEmpty())
        assertEquals(build.manifest.catalogs, next.manifest.catalogs)
        assertEquals(listOf("base", "base"), next.manifest.sources.map { it.objectId })
        assertEquals(listOf(0, 1), next.manifest.sources.map { it.memberIndex })
        assertTrue(PackageSnapshotPlan.createLogical(next.manifest, after, type, pkg).unchanged)
        assertFalse(PackageSnapshotPlan.createLogical(next.manifest, after.map {
            if (it.path == "a") it.copy(inode = 99) else it
        }, type, pkg).unchanged)
    }

    @Test fun logicalPackageFiltersAndIdentityRemainStrict() {
        val build = Logical.flatten(start(listOf(file("a", 1))), "rebased") { null }
        assertTrue(runCatching { PackageSnapshotPlan.validate(build.manifest, type, "another") }.isFailure)
        assertTrue(runCatching { PackageSnapshotPlan.validate(build.manifest, DataType.PACKAGE_DATA, pkg) }.isFailure)
        assertTrue(runCatching { PackageSnapshotPlan.createLogical(build.manifest, listOf(file("cache/bad", 1)), type, pkg) }.isFailure)
    }
}
