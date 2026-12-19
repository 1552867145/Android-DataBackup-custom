package com.xayah.core.util

import org.junit.Assert.*
import org.junit.Test
import com.xayah.core.util.FileSnapshotChainUtil as Chain
import com.xayah.core.util.PackageLogicalSnapshot as Logical

class PackageLogicalSnapshotTest {
    private fun file(path: String, hash: Char = 'a', inode: Long = -1, size: Long = 3) = Chain.SnapshotEntry(
        path, Chain.EntryType.FILE, size, 100, 0x180, 10001, 10001, contentSha256 = hash.toString().repeat(64),
        dev = if (inode < 0) -1 else 1, inode = inode,
    )
    private fun dir(path: String) = Chain.SnapshotEntry(path, Chain.EntryType.DIR, mtime = 100, mode = 0x1c0)
    private fun link(path: String, target: String) = Chain.SnapshotEntry(path, Chain.EntryType.SYMLINK, mtime = 100, mode = 0x1ff, symlinkTarget = target)
    private fun obj(name: String) = Chain.SnapshotObject(name, "$name.tar", "a".repeat(32), 2048, listOf(Chain.ObjectPart("$name.tar", 2048)))
    private fun base(entries: List<Chain.SnapshotEntry>, name: String = "s0") = Chain.SnapshotManifest(
        snapshotId = name, dataType = "user", createdAt = 1000, archivePrefix = "com.test", compressionType = "TAR",
        base = obj("${name}_base"), entries = entries, ancestorIds = emptyList(),
    )
    private fun delta(previous: Chain.SnapshotManifest, entries: List<Chain.SnapshotEntry>, name: String): Chain.SnapshotManifest {
        val diff = Chain.diff(previous.entries, entries)
        val old = previous.entries.associateBy { it.path }
        val files = diff.packedEntries.filter { it.type == Chain.EntryType.FILE }
        val moves = diff.moves.filter { old.getValue(it.from).type == Chain.EntryType.FILE }
        val dead = (diff.tombstones + diff.moves.filter { old.getValue(it.from).type != Chain.EntryType.FILE }.map { it.from }).distinct().sorted()
        return previous.copy(snapshotId = name, parentSnapshotId = previous.snapshotId, createdAt = previous.createdAt + 1000,
            deltaSteps = previous.deltaSteps + Chain.DeltaStep(previous.deltaSteps.size + 1, if (files.isEmpty()) null else obj("${name}_delta"), dead, moves),
            entries = entries, ancestorIds = previous.ancestorIds?.plus(previous.snapshotId))
    }
    private fun flatten(latest: Chain.SnapshotManifest, vararg ancestors: Chain.SnapshotManifest) = Logical.flatten(latest, "r1") { wanted -> ancestors.find { it.snapshotId == wanted } }
    private fun rejected(block: () -> Unit) { try { block(); fail("Expected rejection") } catch (_: IllegalArgumentException) { } catch (_: IllegalStateException) { } }

    @Test fun flattenPreservesContentSourcesAndAllTreeMetadata() {
        val b = base(listOf(dir("old"), file("old/a", inode = 1), file("dead", 'd'), file("replace", 'b'), file("keep", 'e')))
        val d1 = delta(b, listOf(dir("new"), file("new/a", inode = 1), file("replace", 'c'), file("keep", 'e'), dir("empty"), link("link", "new/a")), "s1")
        val d2 = delta(d1, d1.entries.map { if (it.path == "new/a") it.copy(mode = 0x1ff, uid = 123, gid = 456, mtime = 999) else it }, "s2")
        val result = flatten(d2, d1, b)
        assertEquals(d2.snapshotId, result.manifest.snapshotId)
        assertEquals(d2.createdAt, result.manifest.createdAt)
        assertEquals(d2.entries.sortedBy { it.path }, result.manifest.entries)
        assertEquals(setOf(b.base.objectId, "s1_delta"), result.manifest.objects.map { it.objectId }.toSet())
        assertEquals("s0_base", result.manifest.sources.single { it.path == "new/a" }.objectId)
        assertEquals("s1_delta", result.manifest.sources.single { it.path == "replace" }.objectId)
        assertEquals(listOf("dead", "keep", "old/a", "replace"), result.memberCatalogs.getValue("s0_base").members.map { it.path })
        assertTrue(result.memberCatalogs.values.flatMap { it.members }.all { it.destination == null })
        val plans = Logical.replayPlan(result.manifest) { result.memberCatalogs[it.objectId] }
        val mapped = plans.flatMap { p -> p.members.filter { it.destination != null }.map { it.destination } }.toSet()
        assertEquals(setOf("new/a", "replace", "keep"), mapped)
        assertEquals("new/a", plans.single { it.`object`.objectId == "s0_base" }.members.single { it.path == "old/a" }.destination)
    }

    @Test fun deadOnlyObjectsAreDroppedButSelectedObjectsKeepDeadMembers() {
        val b = base(listOf(file("a"), file("dead", 'd')))
        val d1 = delta(b, listOf(file("a", 'b'), file("temporary", 'f')), "s1")
        val d2 = delta(d1, listOf(file("a", 'b')), "s2")
        val result = flatten(d2, d1, b)
        assertEquals(listOf("s1_delta"), result.manifest.objects.map { it.objectId })
        assertEquals(listOf("a", "temporary"), result.memberCatalogs.getValue("s1_delta").members.map { it.path })
        assertNull(Logical.replayPlan(result.manifest) { result.memberCatalogs[it.objectId] }.single().members.last().destination)
    }

    @Test fun emptyFinalTreeNeedsNoObjectButRemainsReadable() {
        val b = base(listOf(file("a")))
        val d = delta(b, listOf(dir("empty"), link("link", "empty")), "s1")
        val build = flatten(d, b)
        assertTrue(build.manifest.objects.isEmpty())
        assertTrue(build.manifest.sources.isEmpty())
        assertTrue(Logical.replayPlan(build.manifest) { error("No catalog needed") }.isEmpty())
        assertEquals(build.manifest, Logical.parseManifest(Logical.serializeManifest(build.manifest)))
    }

    @Test fun codecRoundTripAndUtf8CatalogReferenceAreDeterministic() {
        val b = base(listOf(file("微信", 'a')))
        val build = flatten(b)
        val text = Logical.serializeManifest(build.manifest)
        assertEquals(build.manifest, Logical.parseManifest(text))
        assertEquals(text.toByteArray(Charsets.UTF_8).size.toLong(), Logical.serializedManifestSize(build.manifest))
        val catalog = build.memberCatalogs.values.single()
        val catalogText = Logical.serializeCatalog(catalog)
        assertEquals(catalog, Logical.parseCatalog(catalogText))
        val ref = Logical.catalogRef(catalog)
        assertEquals(catalogText.toByteArray(Charsets.UTF_8).size.toLong(), ref.size)
        assertEquals("members/${catalog.objectId}-${ref.sha256}.json", ref.path)
        assertEquals(Logical.catalogRef(catalog), Logical.catalogRef(Logical.parseCatalog(catalogText)!!))
    }

    @Test fun codecRejectsUnknownDuplicateMissingFieldsAndTrailingInput() {
        val b = flatten(base(listOf(file("a"))))
        val text = Logical.serializeManifest(b.manifest)
        assertNull(Logical.parseManifest(text.replaceFirst("{", "{\"unknown\":1,")))
        assertNull(Logical.parseManifest(text.replaceFirst("{", "{\"schemaVersion\":2,")))
        assertNull(Logical.parseManifest(text.replace("\"memberIndex\":0", "\"memberIndex\":0,\"memberIndex\":0")))
        assertNull(Logical.parseManifest(text.replace("\"memberIndex\":0", "\"memberIndex\":0,\"unknown\":0")))
        assertNull(Logical.parseManifest(text.replace("\"uid\":10001", "\"uid\":10001,\"unknown\":0")))
        assertNull(Logical.parseManifest(text.replace("\"sources\":[{\"path\":\"a\",\"objectId\":\"s0_base\",\"memberIndex\":0}]", "\"sources\":[]")))
        assertNull(Logical.parseManifest(text.dropLast(1)))
        assertNull(Logical.parseManifest("$text {}"))
        assertNull(Logical.parseManifest(text.replace("\"flattenedFrom\":[\"s0\"]", "\"flattenedFrom\":[]").replace("\"representationId\":\"r1\",", "")))
    }

    @Test fun codecRejectsIntegerSyntaxAndOverflowAtEveryRelevantLevel() {
        val text = Logical.serializeManifest(flatten(base(listOf(file("a")))).manifest)
        listOf("2.0", "2e0", "9223372036854775808", "\"2\"").forEach { bad ->
            assertNull(bad, Logical.parseManifest(text.replace("\"schemaVersion\":2", "\"schemaVersion\":$bad")))
        }
        listOf("0.0", "0e0", "2147483648", "-1").forEach { bad ->
            assertNull(bad, Logical.parseManifest(text.replace("\"memberIndex\":0", "\"memberIndex\":$bad")))
        }
        assertNull(Logical.parseManifest(text.replace("\"uid\":10001", "\"uid\":2147483648")))
        assertNull(Logical.parseManifest(text.replace("\"size\":3", "\"size\":3e0")))
        assertNull(Logical.parseManifest(text.replace("\"totalSize\":2048", "\"totalSize\":2048.0")))
    }

    @Test fun replayRejectsMissingCorruptCatalogBadIndexAndSourceMismatch() {
        val build = flatten(base(listOf(file("a"))))
        rejected { Logical.replayPlan(build.manifest) { null } }
        val catalog = build.memberCatalogs.values.single()
        rejected { Logical.replayPlan(build.manifest) { catalog.copy(members = listOf(catalog.members.single().copy(size = 99))) } }
        rejected { Logical.replayPlan(build.manifest.copy(sources = listOf(build.manifest.sources.single().copy(memberIndex = 99)))) { catalog } }
        rejected { Logical.replayPlan(build.manifest.copy(entries = listOf(file("a", 'b')))) { catalog } }
        rejected { Logical.replayPlan(build.manifest.copy(catalogs = listOf(build.manifest.catalogs.single().copy(size = 1)))) { catalog } }
        rejected { Logical.replayPlan(build.manifest.copy(catalogs = listOf(build.manifest.catalogs.single().copy(path = "../bad")))) { catalog } }
        assertNull(Logical.parseCatalog(Logical.serializeCatalog(catalog).replace("\"sha256\":", "\"destination\":\"a\",\"sha256\":")))
    }

    @Test fun strictTreeAcceptsImplicitDirectoriesButRejectsUnsafePathsAndEscapingLinks() {
        for (entries in listOf(listOf(file("d/a")), listOf(file("d/deep/a"), file("d/deep/a.old")))) {
            val original = base(entries)
            val v1 = requireNotNull(Chain.parseManifest(Chain.serializeManifest(original)))
            assertEquals(original.copy(entries = entries.sortedBy { it.path }), v1)
            val built = flatten(v1)
            assertEquals(entries.sortedBy { it.path }, built.manifest.entries)
            assertEquals(built.manifest, Logical.parseManifest(Logical.serializeManifest(built.manifest)))
            assertEquals(entries.map { it.path }.toSet(), Logical.replayPlan(built.manifest) {
                built.memberCatalogs[it.objectId]
            }.flatMap { it.members }.mapNotNull { it.destination }.toSet())
        }
        listOf(listOf(file("../a")), listOf(link("link", "../escape")),
            listOf(dir("d"), link("d/link", "../../escape")),
            listOf(file("a"), file("a/missing/file")), listOf(link("a", "/outside"), file("a/missing/file")),
            listOf(file("a"), file("a")), listOf(file("a").copy(mode = 4096))).forEach { entries ->
            rejected { flatten(base(entries)) }
        }
    }

    @Test fun flattenV1WithAbsoluteSymlinksAndNegativeMtimeRetainsMetadataAndSources() {
        val entries = listOf(file("data").copy(mtime = -123456789), dir("empty").copy(mtime = -1),
            link("absolute", "/data/app/com.tencent.mm/base.apk"), link("missing", "/does/not/exist"),
            link("backslash", "literal\\name"), link("colon", "C:literal"))
        val original = base(entries)
        val roundTrip = requireNotNull(Chain.parseManifest(Chain.serializeManifest(original)))
        assertEquals(original.copy(entries = original.entries.sortedBy { it.path }), roundTrip)
        val built = flatten(roundTrip)
        assertEquals(entries.sortedBy { it.path }, built.manifest.entries)
        assertEquals(built.manifest, Logical.parseManifest(Logical.serializeManifest(built.manifest)))
        val replay = Logical.replayPlan(built.manifest) { built.memberCatalogs[it.objectId] }
        assertEquals(listOf("data"), replay.flatMap { it.members }.mapNotNull { it.destination })
        assertEquals("/data/app/com.tencent.mm/base.apk", built.manifest.entries.single { it.path == "absolute" }.symlinkTarget)
        assertEquals(-123456789L, built.manifest.entries.single { it.path == "data" }.mtime)
    }

    @Test fun flattenAndAdvanceRejectSymlinkDescendantsBeforeSelectingObjects() {
        val unsafe = listOf(link("jump", "/outside"), dir("jump/dir"), file("jump/dir/f"))
        val flattenError = runCatching { flatten(base(unsafe)) }.exceptionOrNull()!!
        assertTrue(flattenError.message.orEmpty(), flattenError.message.orEmpty().contains("ancestor=jump"))
        val before = flatten(base(listOf(file("safe"))))
        val advanceError = runCatching { Logical.advance(before.manifest, unsafe, "s1", "r2", 2000, null, null) }.exceptionOrNull()!!
        assertTrue(advanceError.message.orEmpty(), advanceError.message.orEmpty().contains("ancestor=jump"))
    }

    @Test fun flattenRejectsBrokenParentPrefixCycleOperationsAndPayloadPresence() {
        val b = base(listOf(file("a", inode = 1)))
        val d = delta(b, listOf(file("renamed", inode = 1)), "s1")
        rejected { flatten(d) }
        rejected { flatten(d, b.copy(snapshotId = "wrong")) }
        rejected { flatten(d, b.copy(compressionType = "ZSTD")) }
        rejected { flatten(d.copy(deltaSteps = listOf(d.deltaSteps.single().copy(moves = emptyList()))), b) }
        rejected { flatten(d.copy(deltaSteps = listOf(d.deltaSteps.single().copy(`object` = obj("unexpected")))), b) }
        rejected { flatten(d.copy(parentSnapshotId = "s1"), b) }
        rejected { flatten(d.copy(parentSnapshotId = null), b) }
        val changed = delta(b, listOf(file("a", 'b')), "s1")
        rejected { flatten(changed.copy(deltaSteps = listOf(changed.deltaSteps.single().copy(`object` = null))), b) }
        val d2 = delta(changed, listOf(file("a", 'c')), "s2")
        rejected { flatten(d2, changed.copy(deltaSteps = emptyList()), b) }
        rejected { flatten(d2, changed.copy(base = obj("different")), b) }
    }

    @Test fun advanceRetainsRenamesMetadataAndUsesNewMembersForContentChanges() {
        val before = flatten(base(listOf(file("a", inode = 1), file("dead", 'd'), file("keep", 'e'), file("replace", 'b'))))
        val now = listOf(file("renamed", inode = 1).copy(mode = 0x1ff, uid = 10, gid = 20), file("keep", 'e'),
            file("replace", 'c'), file("added", 'f'), dir("empty"), link("link", "renamed"))
        val payload = obj("s1_new")
        val catalog = Logical.MemberCatalog(objectId = payload.objectId,
            members = listOf(file("added", 'f'), file("replace", 'c')).map { SnapshotTar.Member(it.path, it.size, it.contentSha256!!, null) })
        val after = Logical.advance(before.manifest, now, "s1", "r2", 2000, payload, catalog)
        assertEquals(setOf("s0_base", "s1_new"), after.manifest.objects.map { it.objectId }.toSet())
        assertEquals("s0_base", after.manifest.sources.single { it.path == "renamed" }.objectId)
        assertEquals("s1_new", after.manifest.sources.single { it.path == "replace" }.objectId)
        assertEquals(setOf("s1_new"), after.memberCatalogs.keys)
        assertEquals(before.manifest.catalogs.single(), after.manifest.catalogs.single { it.objectId == "s0_base" })
        val allCatalogs = before.memberCatalogs + after.memberCatalogs
        val replay = Logical.replayPlan(after.manifest) { allCatalogs[it.objectId] }
        assertEquals(now.filter { it.type == Chain.EntryType.FILE }.map { it.path }.toSet(), replay.flatMap { it.members }.mapNotNull { it.destination }.toSet())
        assertEquals(after.manifest, Logical.parseManifest(Logical.serializeManifest(after.manifest)))
    }

    @Test fun advanceMetadataOnlyAndDeleteAllSourcesDoesNotCreatePayload() {
        val b = flatten(base(listOf(file("a", inode = 1))))
        val meta = Logical.advance(b.manifest, listOf(file("renamed", inode = 1).copy(mtime = 888, uid = 99)), "s1", "r2", 2000, null, null)
        assertTrue(meta.memberCatalogs.isEmpty())
        assertEquals(b.manifest.sources.single().copy(path = "renamed"), meta.manifest.sources.single())
        val empty = Logical.advance(meta.manifest, listOf(dir("empty")), "s2", "r3", 3000, null, null)
        assertTrue(empty.manifest.objects.isEmpty())
        assertTrue(empty.manifest.catalogs.isEmpty())
        assertTrue(empty.manifest.sources.isEmpty())
    }

    @Test fun advanceRejectsMissingWrongAndReusedPayload() {
        val b = flatten(base(listOf(file("a"))))
        rejected { Logical.advance(b.manifest, listOf(file("a", 'b')), "s1", "r2", 2000, null, null) }
        val catalog = Logical.MemberCatalog(objectId = "new", members = listOf(SnapshotTar.Member("a", 3, "b".repeat(64), null)))
        rejected { Logical.advance(b.manifest, listOf(file("a", 'b')), "s1", "r2", 2000, obj("new"), catalog.copy(objectId = "wrong")) }
        rejected { Logical.advance(b.manifest, listOf(file("a", 'b')), "s1", "r2", 2000, obj("new"), catalog.copy(members = emptyList())) }
        rejected { Logical.advance(b.manifest, listOf(file("a", 'b')), "s1", "r2", 2000, b.manifest.objects.single(), catalog.copy(objectId = "s0_base")) }
        rejected { Logical.advance(b.manifest, listOf(file("a")), "s1", "r2", 2000, obj("new"), catalog) }
    }

    @Test fun sharedObjectDefinitionsAreWholeAndSourcesAreUnique() {
        val b = flatten(base(listOf(file("a"), file("b", 'b'))))
        assertEquals(1, b.manifest.objects.size)
        assertEquals(2, b.manifest.sources.size)
        rejected { Logical.serializeManifest(b.manifest.copy(objects = b.manifest.objects + b.manifest.objects)) }
        rejected { Logical.serializeManifest(b.manifest.copy(sources = b.manifest.sources.map { it.copy(memberIndex = 0) })) }
        rejected { Logical.serializeManifest(b.manifest.copy(sources = b.manifest.sources.dropLast(1))) }
        rejected { Logical.serializeManifest(b.manifest.copy(catalogs = emptyList())) }
    }
}
