package com.xayah.core.util

import com.google.gson.GsonBuilder
import org.junit.Assert.*
import org.junit.Test
import java.io.ByteArrayInputStream
import java.io.InputStream
import com.xayah.core.util.FileSnapshotChainUtil as Chain
import com.xayah.core.util.PackageLogicalSnapshot as Logical

class PackageMaintenanceLogicalPreviewTest {
    private class ReadOnlyStore : PackageMaintenanceReadStore {
        val files = linkedMapOf<String, ByteArray>()
        val dirs = linkedSetOf<String>()
        val reads = mutableListOf<String>()
        val lists = mutableListOf<Pair<String, Boolean>>()
        fun mkdir(path: String) { var current = path; while (current.isNotEmpty()) { dirs += current; current = current.substringBeforeLast('/', "") } }
        fun put(path: String, text: String) { mkdir(path.substringBeforeLast('/')); files[path] = text.toByteArray(Charsets.UTF_8) }
        override fun listDirectory(path: String, refresh: Boolean): List<SnapshotRemoteStore.RemoteEntry>? {
            lists += path to refresh
            if (path !in dirs) return null
            return files.filterKeys { it.substringBeforeLast('/') == path }.map { (name, bytes) -> SnapshotRemoteStore.RemoteEntry(name.substringAfterLast('/'), bytes.size.toLong(), false) } +
                dirs.filter { it != path && it.substringBeforeLast('/') == path }.map { SnapshotRemoteStore.RemoteEntry(it.substringAfterLast('/'), -1, true) }
        }
        override fun openMetadata(path: String): InputStream? {
            check("/objects/" !in path) { "Archive GET forbidden" }; reads += path
            return files[path]?.let(::ByteArrayInputStream)
        }
    }
    private class Fixture {
        val store = ReadOnlyStore()
        val request = PackageMaintenancePreview.Request("codex-phase3-isolated", "com.test", keepLatest = 1)
        val root = Chain.packagesRoot(request.remote, request.packageName, 0)
        val object0 = Chain.SnapshotObject("base", "base.tar", "a".repeat(32), 10, listOf(Chain.ObjectPart("base.tar", 10)))
        val base = Chain.SnapshotManifest(snapshotId = "s0", dataType = "user", createdAt = 1000, archivePrefix = "com.test", compressionType = "TAR",
            base = object0, entries = listOf(Chain.SnapshotEntry("a", Chain.EntryType.FILE, 1, 1, 384, contentSha256 = "a".repeat(64))), ancestorIds = emptyList())
        val build = Logical.flatten(base, "r0") { null }
        init {
            store.mkdir("$root/snapshots"); store.mkdir("$root/objects"); store.mkdir("${request.remote}/apps")
            store.put("$root/snapshots/s0.json", Chain.serializeManifest(base))
            store.put("$root/objects/base/base.tar", "0123456789")
            store.put("$root/objects/base/base.tar.md5", "${object0.md5}\n")
            head(Chain.SnapshotHead(snapshots = mapOf("user" to "s0")))
        }
        fun head(head: Chain.SnapshotHead) = store.put("$root/${Chain.HEAD_FILE_NAME}", Chain.serializeHead(head))
        fun add(build: Logical.Build, checksum: Boolean = true, catalogs: Boolean = true) {
            val m = build.manifest
            val text = Logical.serializeManifest(m)
            store.put("$root/representations/${m.representationId}.json", text)
            if (checksum) store.put("$root/representations/${m.representationId}.sha256", PackageLogicalSnapshotStore.checksumText(PackageLogicalSnapshotStore.sha256(text), m.representationId))
            if (catalogs) for (ref in m.catalogs) store.put("$root/${ref.path}", Logical.serializeCatalog(build.memberCatalogs.getValue(ref.objectId)))
        }
        fun journal(build: Logical.Build, state: String = "PLANNED", oldHead: Chain.SnapshotHead = Chain.SnapshotHead(snapshots = mapOf("user" to "s0"))) {
            val m = build.manifest
            val json = Logical.serializeManifest(m)
            val docs = listOf(PackageRebaseCoordinator.Observation("$root/representations/${m.representationId}.json", json.toByteArray().size.toLong(), PackageLogicalSnapshotStore.sha256(json)))
            val newHead = oldHead.copy(schemaVersion = 2, representations = oldHead.representations + ("user" to m.representationId))
            val journal = PackageRebaseCoordinator.Journal(state = state, planId = "test-plan", scope = root, triggerReason = "test",
                heads = listOf(PackageRebaseCoordinator.HeadChange("$root/${Chain.HEAD_FILE_NAME}", Chain.serializeHead(oldHead), Chain.serializeHead(newHead))),
                documents = docs, snapshotIds = setOf("s0"), objectIds = setOf("base"))
            store.put("$root/maintenance/rebase-test-plan-${state.lowercase()}.json", GsonBuilder().disableHtmlEscaping().create().toJson(journal))
        }
        fun preview() = PackageMaintenancePreview(store).preview(request)
        fun activate(build: Logical.Build = this.build) { add(build); head(Chain.SnapshotHead(2, mapOf("user" to build.manifest.snapshotId), mapOf("user" to build.manifest.representationId))) }
    }
    private fun blocked(plan: PackageMaintenancePreview.Plan) {
        assertFalse(plan.complete); assertFalse(plan.executionAllowed); assertTrue(plan.candidates.isEmpty()); assertEquals(0L, plan.estimatedReleaseBytes)
    }

    @Test fun standaloneV2DoesNotDependOnFlattenedFromOrAnyV1Manifest() {
        val f = Fixture(); f.activate()
        f.store.files.remove("${f.root}/snapshots/s0.json")
        val plan = f.preview()
        assertTrue(plan.blockedReasons.joinToString(), plan.complete)
        assertEquals(setOf("s0"), plan.retainedSnapshotIds)
        assertEquals(setOf("base"), plan.retainedObjects.map { it.objectId }.toSet())
        assertTrue(plan.candidates.isEmpty())
        assertTrue(f.store.reads.none { "/objects/" in it })
    }

    @Test fun multipleV2SnapshotsShareOneObjectWithoutGcCandidate() {
        val f = Fixture(); f.activate()
        val next = f.build.copy(manifest = f.build.manifest.copy(snapshotId = "s1", representationId = "r1", createdAt = 2000))
        f.add(next)
        f.head(Chain.SnapshotHead(2, mapOf("user" to "s1"), mapOf("user" to "r1")))
        f.store.files.remove("${f.root}/snapshots/s0.json")
        val plan = f.preview()
        assertTrue(plan.blockedReasons.joinToString(), plan.complete)
        assertEquals(setOf("s1"), plan.retainedSnapshotIds)
        assertEquals(setOf("s0"), plan.retirementSnapshotIds)
        assertTrue(plan.candidates.isEmpty())
        assertTrue(plan.retainedObjects.single().referencedBy.contains("s1/r1"))
    }

    @Test fun activeV2MissingChecksumCatalogOrBadSourceAbortsWithZeroCandidates() {
        for (case in 0..2) {
            val f = Fixture(); f.activate()
            when (case) {
                0 -> f.store.files.remove("${f.root}/representations/r0.sha256")
                1 -> f.store.files.remove("${f.root}/${f.build.manifest.catalogs.single().path}")
                2 -> {
                    val bad = f.build.copy(manifest = f.build.manifest.copy(sources = f.build.manifest.sources.map { it.copy(memberIndex = 999) }))
                    f.add(bad)
                }
            }
            blocked(f.preview())
        }
    }

    @Test fun exactPendingJsonMissingChecksumAndCatalogIsRecognizedOrphan() {
        val f = Fixture(); f.add(f.build, checksum = false, catalogs = false); f.journal(f.build)
        val before = f.store.files.mapValues { it.value.toList() }
        val plan = f.preview()
        assertTrue(plan.blockedReasons.joinToString(), plan.complete)
        assertEquals(setOf("r0"), plan.orphanRepresentations)
        assertTrue(plan.candidates.isEmpty())
        assertEquals(setOf("s0"), plan.retainedSnapshotIds)
        assertEquals(before, f.store.files.mapValues { it.value.toList() })
        assertTrue(plan.renderText().contains("未提交表示保留：r0"))
    }

    @Test fun exactRolledBackOrphanRemainsPreviewableAfterDailyHeadAdvances() {
        val f = Fixture(); f.add(f.build, checksum = false, catalogs = false); f.journal(f.build, "ROLLED_BACK")
        val next = f.base.copy(snapshotId = "s1", createdAt = 2000)
        f.store.put("${f.root}/snapshots/s1.json", Chain.serializeManifest(next))
        f.head(Chain.SnapshotHead(snapshots = mapOf("user" to "s1")))
        val plan = f.preview()
        assertTrue(plan.blockedReasons.joinToString(), plan.complete)
        assertEquals(setOf("r0"), plan.orphanRepresentations)
        assertTrue(plan.retainedSnapshotIds.contains("s0"))
        assertTrue(plan.candidates.isEmpty())
    }

    @Test fun pendingJsonReferencedByActualHeadCannotBeSkippedAsOrphan() {
        val f = Fixture(); f.add(f.build, checksum = false, catalogs = false); f.journal(f.build)
        f.head(Chain.SnapshotHead(2, mapOf("user" to "s0"), mapOf("user" to "r0")))
        blocked(f.preview())
    }

    @Test fun versionHeadReferenceToOtherwiseInactiveOrphanStillAborts() {
        val f = Fixture(); f.add(f.build, checksum = false, catalogs = false); f.journal(f.build)
        f.store.put("${f.request.remote}/apps/com.test/user_0@20261218/${Chain.HEAD_FILE_NAME}",
            Chain.serializeHead(Chain.SnapshotHead(2, mapOf("user" to "s0"), mapOf("user" to "r0"))))
        blocked(f.preview())
    }

    @Test fun unknownOrCommittedMissingChecksumAndChangedRegisteredJsonAreNotOrphans() {
        for (case in 0..2) {
            val f = Fixture(); f.add(f.build, checksum = false, catalogs = false)
            when (case) {
                1 -> f.journal(f.build, "COMMITTED")
                2 -> { f.journal(f.build); f.store.files["${f.root}/representations/r0.json"] = "{}".toByteArray() }
            }
            blocked(f.preview())
        }
    }

    @Test fun v2OnlyCatalogObjectDefinitionDoesNotRequireV1EnvelopeTree() {
        val f = Fixture(); f.activate(); f.store.files.remove("${f.root}/snapshots/s0.json")
        f.store.put("${f.root}/maintenance/catalog.json", "{\"schemaVersion\":1,\"pendingObjectIds\":[\"base\"],\"objects\":[${GsonBuilder().create().toJson(f.object0)}]}")
        val plan = f.preview()
        assertTrue(plan.blockedReasons.joinToString(), plan.complete)
        assertTrue(plan.candidates.isEmpty())
        assertTrue(plan.retainedObjects.single().referencedBy.contains("未完成事务"))
    }

    @Test fun pendingOldSnapshotRootsProtectCompleteV1ObjectReferences() {
        val f = Fixture(); f.add(f.build, checksum = false, catalogs = false); f.journal(f.build)
        val other = f.object0.copy(objectId = "other", archiveName = "other.tar", parts = listOf(Chain.ObjectPart("other.tar", 10)))
        f.store.put("${f.root}/objects/other/other.tar", "0123456789")
        f.store.put("${f.root}/objects/other/other.tar.md5", "${other.md5}\n")
        f.store.put("${f.root}/snapshots/historical.json", Chain.serializeManifest(f.base.copy(snapshotId = "historical", createdAt = 500, base = other)))
        f.store.put("${f.root}/maintenance/catalog.json", "{\"schemaVersion\":1,\"protectedSnapshotIds\":[\"historical\"]}")
        val plan = f.preview()
        assertTrue(plan.blockedReasons.joinToString(), plan.complete)
        assertEquals(setOf("base", "other"), plan.retainedObjects.map { it.objectId }.toSet())
        assertTrue(plan.candidates.isEmpty())
    }
}
