package com.xayah.core.util

import com.google.gson.JsonArray
import com.google.gson.JsonObject
import com.google.gson.JsonParser
import org.junit.Assert.*
import org.junit.Test
import java.io.ByteArrayInputStream
import java.io.IOException
import java.io.InputStream

class PackageGcCoordinatorTest {
    private class Store : PackageGcStore {
        val data = linkedMapOf<String, ByteArray>()
        val dirs = linkedSetOf<String>()
        val writes = mutableListOf<String>()
        val deletes = mutableListOf<String>()
        val opens = mutableListOf<String>()
        val lists = mutableListOf<String>()
        var isolation = true
        var listingHook: ((String, Int, List<SnapshotRemoteStore.RemoteEntry>?) -> List<SnapshotRemoteStore.RemoteEntry>?)? = null
        var readHook: ((String, Int) -> Unit)? = null
        var writeHook: ((String) -> Unit)? = null
        var deleteHook: ((String) -> Unit)? = null
        var pruneEmptyObjectDirectories = false
        private val listCount = mutableMapOf<String, Int>()
        private val readCount = mutableMapOf<String, Int>()
        private fun parent(path: String) = path.substringBeforeLast('/', "")
        fun mkdir(path: String) { var p = path; while (p.isNotEmpty()) { dirs += p; p = parent(p) } }
        fun put(path: String, value: String) = put(path, value.toByteArray(Charsets.UTF_8))
        fun put(path: String, value: ByteArray) { mkdir(parent(path)); data[path] = value }
        fun resetCounters() { writes.clear(); deletes.clear(); opens.clear(); lists.clear(); listCount.clear(); readCount.clear() }
        override fun requireIsolation() { require(isolation) { "real directory locked" } }
        override fun listDirectory(path: String, refresh: Boolean): List<SnapshotRemoteStore.RemoteEntry>? {
            assertTrue(refresh); lists += path
            val count = listCount.getOrDefault(path, 0) + 1; listCount[path] = count
            val items = if (path !in dirs) null else data.filterKeys { parent(it) == path }.map { (p, b) -> SnapshotRemoteStore.RemoteEntry(p.substringAfterLast('/'), b.size.toLong(), false) } +
                dirs.filter { parent(it) == path && it != path }.map { SnapshotRemoteStore.RemoteEntry(it.substringAfterLast('/'), -1, true) }
            val hook = listingHook
            return if (hook == null) items else hook(path, count, items)
        }
        override fun openMetadata(path: String): InputStream? {
            assertFalse("object GET: $path", "/objects/" in path); opens += path
            val count = readCount.getOrDefault(path, 0) + 1; readCount[path] = count; readHook?.invoke(path, count)
            return data[path]?.let(::ByteArrayInputStream)
        }
        override fun writeNewMaintenance(path: String, text: String) {
            val bytes = text.toByteArray(Charsets.UTF_8); val old = data[path]
            require(old == null || old.contentEquals(bytes)) { "immutable collision" }
            if (old == null) { writes += path; put(path, bytes) }
            writeHook?.invoke(path)
        }
        override fun replaceState(path: String, expectedText: String?, text: String) {
            val actual = data[path]?.toString(Charsets.UTF_8)
            if (actual == text) return
            require(actual == expectedText) { "CAS stale" }; writes += path; put(path, text); writeHook?.invoke(path)
        }
        override fun deleteFile(path: String, expectedSize: Long) {
            deleteHook?.invoke(path)
            data[path]?.let { require(it.size.toLong() == expectedSize); deletes += path; data.remove(path) }
            val dir = parent(path)
            if (pruneEmptyObjectDirectories && "/objects/" in dir && data.keys.none { parent(it) == dir }) dirs.remove(dir)
        }
    }
    private class Fixture(val flat: Boolean = true) {
        val remote = "codex-phase4-isolated"
        val pkg = "com.codex.gctest"
        val root = FileSnapshotChainUtil.packagesRoot(remote, pkg, 0)
        val store = Store()
        var now = 1_000L
        val a = obj("a")
        val b = obj("b")
        val s0 = manifest("s0", 10, a, "a".repeat(64))
        val s1 = manifest("s1", 20, a, "b".repeat(64), parent = "s0", delta = b)
        init {
            store.mkdir("$root/snapshots"); store.mkdir("$root/objects"); store.mkdir("$remote/apps")
            addObject(a); addObject(b); addManifest(s0); addManifest(s1)
            if (flat) {
                val built = PackageLogicalSnapshot.flatten(s1, "flat-s1") { if (it == "s0") s0 else null }
                val m = built.manifest; val text = PackageLogicalSnapshot.serializeManifest(m)
                store.put("$root/representations/flat-s1.json", text)
                store.put("$root/representations/flat-s1.sha256", "${PackageGcCoordinator.hash(text)}  flat-s1.json\n")
                m.catalogs.forEach { ref -> store.put("$root/${ref.path}", PackageLogicalSnapshot.serializeCatalog(built.memberCatalogs.getValue(ref.objectId))) }
                head("s1", "flat-s1")
            } else head("s1")
        }
        fun obj(id: String) = FileSnapshotChainUtil.SnapshotObject(id, "$id.tar", "a".repeat(32), 10, listOf(FileSnapshotChainUtil.ObjectPart("$id.tar", 10)))
        fun manifest(id: String, time: Long, base: FileSnapshotChainUtil.SnapshotObject, hash: String, parent: String? = null, delta: FileSnapshotChainUtil.SnapshotObject? = null) =
            FileSnapshotChainUtil.SnapshotManifest(snapshotId = id, dataType = "user", createdAt = time, archivePrefix = pkg, compressionType = "TAR", base = base,
                parentSnapshotId = parent, ancestorIds = if (parent == null) emptyList() else listOf(parent),
                deltaSteps = if (parent == null) emptyList() else listOf(FileSnapshotChainUtil.DeltaStep(sequence = 1, `object` = delta)),
                entries = listOf(FileSnapshotChainUtil.SnapshotEntry("f", FileSnapshotChainUtil.EntryType.FILE, 4, 1, 420, 0, 0, contentSha256 = hash)))
        fun addManifest(m: FileSnapshotChainUtil.SnapshotManifest) = store.put("$root/snapshots/${m.snapshotId}.json", FileSnapshotChainUtil.serializeManifest(m))
        fun addObject(o: FileSnapshotChainUtil.SnapshotObject) { o.parts.forEach { store.put("$root/objects/${o.objectId}/${it.name}", ByteArray(it.size.toInt())) }; store.put("$root/objects/${o.objectId}/${o.archiveName}.md5", "${o.md5}  ${o.archiveName}\n") }
        fun head(sid: String, rep: String? = null, path: String = "$root/${FileSnapshotChainUtil.HEAD_FILE_NAME}") = store.put(path, FileSnapshotChainUtil.serializeHead(FileSnapshotChainUtil.SnapshotHead(if (rep == null) 1 else 2, mapOf("user" to sid), if (rep == null) emptyMap() else mapOf("user" to rep))))
        fun history(sid: String = "s0", rep: String? = null): String { val dir = "$remote/apps/$pkg/user_0@100"; head(sid, rep, "$dir/${FileSnapshotChainUtil.HEAD_FILE_NAME}"); return dir }
        fun request(n: Int? = 1, protected: Set<String> = emptySet(), versions: Set<String> = emptySet(), verified: Boolean = true) = PackageGcCoordinator.Request(
            PackageMaintenancePreview.Request(remote, pkg, keepLatest = n, protectedSnapshotIds = protected, capability = if (verified) PackageMaintenancePreview.Capability.VERIFIED else PackageMaintenancePreview.Capability.UNKNOWN), 100, versions)
        fun coordinator(cp: (String) -> Unit = {}) = PackageGcCoordinator(store, clock = { now }, checkpoint = cp)
        fun plan(action: PackageGcCoordinator.Action = PackageGcCoordinator.Action.QUARANTINE, request: PackageGcCoordinator.Request = request(), id: String = "q1") = coordinator().prepare(request, action, id)
        fun quarantine(request: PackageGcCoordinator.Request = request()): PackageGcCoordinator.Plan { val p = plan(request = request); assertTrue(p.blockedReasons.toString(), p.complete); assertEquals("COMMITTED", coordinator().execute(p, store).status); return p }
        fun state() = PackageGcCoordinator.parseState(store.data.getValue("$root/maintenance/gc-state.json").toString(Charsets.UTF_8))
    }

    @Test fun hiddenPendingHeadRecordAbortsGcBeforeAnyDelete() {
        val f = Fixture()
        val pending = "${f.root}/${SnapshotHeadPublicationGuard.RECOVERY_FILE_NAME}"
        f.store.put(pending, "interrupted or malformed record")
        f.store.listingHook = { _, _, entries -> entries?.filter { it.name != SnapshotHeadPublicationGuard.RECOVERY_FILE_NAME } }
        val plan = f.plan()
        assertFalse(plan.complete)
        assertTrue(plan.blockedReasons.any { "head发布恢复记录" in it })
        assertTrue(pending in f.store.opens)
        assertEquals("ABORTED", f.coordinator().execute(plan, f.store).status)
        assertTrue(f.store.deletes.isEmpty())
    }

    @Test fun pendingHeadRecordAddedAfterSweepPreviewInvalidatesExecution() {
        val f = Fixture()
        f.quarantine()
        f.now = 1100
        val plan = f.plan(PackageGcCoordinator.Action.SWEEP, id = "sweep")
        assertTrue(plan.complete)
        f.store.put("${f.root}/${SnapshotHeadPublicationGuard.RECOVERY_FILE_NAME}", "pending")
        val result = f.coordinator().execute(plan, f.store)
        assertEquals("ABORTED", result.status)
        assertTrue(f.store.deletes.isEmpty())
        assertTrue(f.store.data.containsKey("${f.root}/objects/a/a.tar"))
    }

    @Test fun failureToProbeFixedRecoveryRecordAbortsGc() {
        val f = Fixture()
        f.store.readHook = { path, _ -> if (path.endsWith(SnapshotHeadPublicationGuard.RECOVERY_FILE_NAME)) throw IOException("timeout") }
        assertFalse(f.plan().complete)
        assertTrue(f.store.deletes.isEmpty())
    }

    @Test fun logicalHeadReleasesOldBaseOnlyAfterRetirement() { val f = Fixture(); val p = f.plan(); assertTrue(p.blockedReasons.toString(), p.complete); assertEquals(setOf("s0"), p.retirementSnapshotIds); assertEquals(listOf("a"), p.quarantine.map { it.objectId }); assertEquals(setOf("b"), p.retainedObjects.map { it.objectId }.toSet()) }
    @Test fun unconfiguredRetentionKeepsHistoryAndNeverDeletes() { val f = Fixture(); val before = f.store.data.mapValues { it.value.copyOf() }; val p = f.plan(request = f.request(n = null)); assertTrue(p.complete); assertTrue(p.quarantine.isEmpty()); assertTrue(p.retirementSnapshotIds.isEmpty()); assertTrue(f.store.writes.isEmpty()); assertTrue(f.store.deletes.isEmpty()); assertEquals(before.keys, f.store.data.keys) }
    @Test fun multipleSnapshotsSharingObjectKeepIt() { val f = Fixture(); val p = f.plan(request = f.request(n = 2)); assertTrue(p.complete); assertTrue(p.quarantine.isEmpty()); assertTrue(p.retainedObjects.single { it.objectId == "a" }.referencedBy.contains("s0")) }
    @Test fun protectedSnapshotWinsOverRetention() { val f = Fixture(); val p = f.plan(request = f.request(protected = setOf("s0"))); assertTrue(p.complete); assertTrue(p.quarantine.isEmpty()); assertTrue("s0" in p.retainedSnapshotIds) }
    @Test fun historicalVersionCanRetireButProtectedVersionIsKept() { val f = Fixture(); val dir = f.history(); val p = f.plan(); assertTrue(p.complete); assertEquals(setOf(dir), p.retirementVersionDirs); assertEquals(listOf("a"), p.quarantine.map { it.objectId }); val protected = f.plan(request = f.request(versions = setOf(dir))); assertTrue(protected.complete); assertTrue(protected.retirementVersionDirs.isEmpty()); assertTrue(protected.quarantine.isEmpty()) }
    @Test fun v1ParentChainBlocksBaseRetirement() { val f = Fixture(false); val p = f.plan(); assertTrue(p.complete); assertTrue(p.quarantine.isEmpty()); assertTrue("s0" in p.blockedRetirementSnapshotIds) }
    @Test fun dryRunHasZeroMutationsAndZeroObjectReads() { val f = Fixture(); val p = f.plan(); assertTrue(p.complete); assertTrue(f.store.writes.isEmpty()); assertTrue(f.store.deletes.isEmpty()); assertTrue(f.store.opens.none { "/objects/" in it }); assertTrue(p.metadataReads > 0) }
    @Test fun unknownBackendIsPreviewOnly() { val f = Fixture(); val p = f.plan(request = f.request(verified = false)); assertTrue(p.complete); assertFalse(p.executionAllowed); assertEquals("ABORTED", f.coordinator().execute(p, f.store).status); assertTrue(f.store.writes.isEmpty()); assertTrue(f.store.deletes.isEmpty()) }
    @Test fun missingManifestAbortsWholeGc() { val f = Fixture(); f.store.data.remove("${f.root}/snapshots/s0.json"); val p = f.plan(); assertFalse(p.complete); assertTrue(f.store.deletes.isEmpty()); assertEquals("ABORTED", f.coordinator().execute(p, f.store).status) }
    @Test fun damagedRetiredManifestStillAborts() { val f = Fixture(); f.quarantine(); f.store.put("${f.root}/snapshots/s0.json", "{bad}"); val p = f.plan(PackageGcCoordinator.Action.SWEEP, id = "sweep"); assertFalse(p.complete); assertTrue(f.store.deletes.isEmpty()) }
    @Test fun activePartMissingAbortsEvenWhenMarkedStateExists() { val f = Fixture(); f.quarantine(); f.store.data.remove("${f.root}/objects/b/b.tar"); assertFalse(f.plan(PackageGcCoordinator.Action.SWEEP).complete); assertTrue(f.store.deletes.isEmpty()) }
    @Test fun unregisteredMissingCandidatePartFailsClosed() { val f = Fixture(); f.store.data.remove("${f.root}/objects/a/a.tar"); assertFalse(f.plan().complete); assertTrue(f.store.deletes.isEmpty()) }
    @Test fun changedRefreshListingAbortsBeforeAnyWrite() { val f = Fixture(); f.store.listingHook = { path, count, items -> if (path.endsWith("/objects/a") && count == 2) items?.drop(1) else items }; val p = f.plan(); assertFalse(p.complete); assertTrue(f.store.writes.isEmpty()); assertTrue(f.store.deletes.isEmpty()) }
    @Test fun timeoutDuringListAbortsBeforeAnyWrite() { val f = Fixture(); f.store.listingHook = { path, _, items -> if (path.endsWith("/objects")) throw IOException("timeout") else items }; assertFalse(f.plan().complete); assertTrue(f.store.deletes.isEmpty()) }
    @Test fun sameSizeManifestMutationIsDetected() { val f = Fixture(); f.store.readHook = { path, count -> if (path.endsWith("/snapshots/s0.json") && count == 2) { val old = f.store.data.getValue(path).toString(Charsets.UTF_8); f.store.put(path, old.replace("\"createdAt\":10", "\"createdAt\":11")) } }; val p = f.plan(); assertFalse(p.complete); assertTrue(f.store.deletes.isEmpty()) }
    @Test fun quarantineIsOriginalLocationAndGraceStartsAtExecution() { val f = Fixture(); val p = f.plan(); f.now += 1000; val r = f.coordinator().execute(p, f.store); assertEquals("COMMITTED", r.status); val mark = f.state().objects.single(); assertEquals(2000L, mark.markedAt); assertEquals(2100L, mark.purgeAfter); assertTrue(f.store.data.containsKey("${f.root}/objects/a/a.tar")); assertTrue(f.store.deletes.isEmpty()); assertEquals(1, r.quarantinedObjects) }
    @Test fun beforeGraceSweepDoesNotDelete() { val f = Fixture(); f.quarantine(); f.now = 1099; val p = f.plan(PackageGcCoordinator.Action.SWEEP, id = "sweep"); assertTrue(p.complete); assertTrue(p.purge.isEmpty()); assertEquals("COMMITTED", f.coordinator().execute(p, f.store).status); assertTrue(f.store.deletes.isEmpty()) }
    @Test fun exactGraceBoundaryDeletesOnlyUnreferencedFiles() { val f = Fixture(); f.quarantine(); f.now = 1100; val p = f.plan(PackageGcCoordinator.Action.SWEEP, id = "sweep"); assertTrue(p.blockedReasons.toString(), p.complete); assertEquals(listOf("a"), p.purge.map { it.objectId }); val r = f.coordinator().execute(p, f.store); assertEquals(r.failures.toString(), "COMMITTED", r.status); assertEquals(2, f.store.deletes.size); assertTrue(f.store.deletes.all { "/objects/a/" in it }); assertTrue(f.store.data.containsKey("${f.root}/objects/b/b.tar")); assertEquals("DELETED", f.state().objects.single().status); assertTrue(f.plan(PackageGcCoordinator.Action.SWEEP, id = "after").complete) }
    @Test fun newlyReferencedObjectRejectsOldPlanAndFreshPlanCancelsMarker() { val f = Fixture(); f.quarantine(); f.now = 1100; val old = f.plan(PackageGcCoordinator.Action.SWEEP, id = "sweep"); val dir = f.history(); val request = f.request(versions = setOf(dir)); val r = f.coordinator().execute(old, f.store); assertEquals("ABORTED", r.status); assertTrue(f.store.deletes.isEmpty()); val fresh = f.plan(request = request, id = "restore"); assertTrue(fresh.complete); assertEquals(setOf("a"), fresh.cancelledObjectIds); assertEquals("COMMITTED", f.coordinator().execute(fresh, f.store).status); assertTrue(f.state().objects.isEmpty()); assertTrue(f.state().protectedVersionDirs.contains(dir)) }
    @Test fun newProtectionReactivatesRetiredSnapshotAndCancelsMarker() { val f = Fixture(); f.quarantine(); val p = f.plan(request = f.request(protected = setOf("s0")), id = "protect"); assertTrue(p.complete); assertEquals(setOf("a"), p.cancelledObjectIds); assertFalse("s0" in p.retirementSnapshotIds); assertEquals("COMMITTED", f.coordinator().execute(p, f.store).status); assertFalse("s0" in f.state().retiredSnapshotIds) }
    @Test fun processTerminationAfterPlanCanResumeWithoutDuplicateCommit() { val f = Fixture(); val p = f.plan(); try { f.coordinator { if (it == "after-plan") throw AssertionError("kill") }.execute(p, f.store); fail("expected kill") } catch (_: AssertionError) {}; val r = f.coordinator().execute(p, f.store); assertEquals(r.failures.toString(), "COMMITTED", r.status); assertEquals(1, f.store.writes.count { it.endsWith("gc-q1.json") }); assertTrue(f.store.deletes.isEmpty()) }
    @Test fun processTerminationAfterDeleteCanResumeIntentWithoutDuplicateDelete() { val f = Fixture(); f.quarantine(); f.now = 1100; val p = f.plan(PackageGcCoordinator.Action.SWEEP, id = "sweep"); try { f.coordinator { if (it.startsWith("after-delete:")) throw AssertionError("kill") }.execute(p, f.store); fail("expected kill") } catch (_: AssertionError) {}; val state = f.state().objects.single(); assertEquals("PURGING", state.status); assertNotNull(state.deletingPath); val r = f.coordinator().execute(p, f.store); assertEquals(r.failures.toString(), "COMMITTED", r.status); assertEquals(2, f.store.deletes.size); assertEquals(2, f.store.deletes.toSet().size) }
    @Test fun partialDeleteFailureKeepsIntentAndResumes() { val f = Fixture(); f.quarantine(); f.now = 1100; val p = f.plan(PackageGcCoordinator.Action.SWEEP, id = "sweep"); f.store.deleteHook = { if (it.endsWith(".md5")) throw IOException("503") }; val r = f.coordinator().execute(p, f.store); assertEquals("PARTIAL", r.status); assertEquals(1, r.deletedFiles); assertTrue(f.store.data.containsKey("${f.root}/objects/b/b.tar")); f.store.deleteHook = null; val resumed = f.coordinator().execute(p, f.store); assertEquals(resumed.failures.toString(), "COMMITTED", resumed.status); assertEquals(2, f.store.deletes.size) }
    @Test fun immutablePlanCollisionNeverDeletes() { val f = Fixture(); val p = f.plan(); f.store.put("${f.root}/maintenance/gc-q1.json", "{}\n"); val r = f.coordinator().execute(p, f.store); assertEquals("ABORTED", r.status); assertTrue(f.store.deletes.isEmpty()) }
    @Test fun conditionalStateFailureNeverDeletes() { val f = Fixture(); val p = f.plan(); f.store.writeHook = { if (it.endsWith("gc-q1.json")) f.store.put("${f.root}/maintenance/gc-state.json", "unknown") }; val r = f.coordinator().execute(p, f.store); assertEquals("ABORTED", r.status); assertTrue(f.store.deletes.isEmpty()) }
    @Test fun unknownObjectsAreRetainedWithoutObjectGet() { val f = Fixture(); f.store.put("${f.root}/objects/unknown/file.dat", ByteArray(40)); val p = f.plan(); assertTrue(p.complete); assertEquals(setOf("unknown"), p.unknownObjects); assertTrue(p.quarantine.none { it.objectId == "unknown" }); assertTrue(f.store.opens.none { "/objects/" in it }) }
    @Test fun previewCompatibilityWorksAfterPermanentDeletion() { val f = Fixture(); f.quarantine(); f.now = 1100; val p = f.plan(PackageGcCoordinator.Action.SWEEP, id = "sweep"); assertEquals("COMMITTED", f.coordinator().execute(p, f.store).status); val preview = PackageMaintenancePreview(f.store).preview(f.request().preview); assertTrue(preview.blockedReasons.toString(), preview.complete); assertEquals(setOf("b"), preview.retainedObjects.map { it.objectId }.toSet()) }
    @Test fun stateRejectsDuplicateTrailingNumbersAndUnknownFields() { val f = Fixture(); f.quarantine(); val text = f.store.data.getValue("${f.root}/maintenance/gc-state.json").toString(Charsets.UTF_8); for (bad in listOf(text + "{}", text.replace("\"schemaVersion\":1", "\"schemaVersion\":1.0"), text.replace("\"schemaVersion\":1", "\"schemaVersion\":4294967297"), text.replace("\"kind\":", "\"unknown\":1,\"kind\":"), text.replace("\"schemaVersion\":1", "\"schemaVersion\":1,\"schemaVersion\":1"))) { try { PackageGcCoordinator.parseState(bad); fail("accepted invalid state") } catch (_: Exception) {} } }
    @Test fun committedRebaseDoesNotPermanentlyPinOldObjectsButPendingDoes() { val f = Fixture(); val old = FileSnapshotChainUtil.serializeHead(FileSnapshotChainUtil.SnapshotHead(snapshots = mapOf("user" to "s1"))); val new = f.store.data.getValue("${f.root}/${FileSnapshotChainUtil.HEAD_FILE_NAME}").toString(Charsets.UTF_8); val j = PackageRebaseCoordinator.Journal(state = "COMMITTED", planId = "reb", scope = f.root, triggerReason = "test", heads = listOf(PackageRebaseCoordinator.HeadChange("${f.root}/${FileSnapshotChainUtil.HEAD_FILE_NAME}", old, new)), documents = emptyList(), snapshotIds = setOf("s1"), objectIds = setOf("a", "b")); val gson = com.google.gson.GsonBuilder().disableHtmlEscaping().create(); f.store.put("${f.root}/maintenance/rebase-reb-committed.json", gson.toJson(j)); assertEquals(listOf("a"), f.plan().quarantine.map { it.objectId }); f.store.data.remove("${f.root}/maintenance/rebase-reb-committed.json"); f.store.put("${f.root}/maintenance/rebase-reb-prepared.json", gson.toJson(j.copy(state = "PREPARED"))); val p = f.plan(); assertTrue(p.complete); assertTrue(p.quarantine.isEmpty()) }

    @Test fun shortenedGraceInSameSizeStateIsRejectedBeforeDelete() {
        val f = Fixture(); f.quarantine(); f.now = 1100
        val path = "${f.root}/maintenance/gc-state.json"
        val original = f.store.data.getValue(path).toString(Charsets.UTF_8)
        val changed = original.replace("\"purgeAfter\":1100", "\"purgeAfter\":1099")
        assertNotEquals(original, changed); assertEquals(original.length, changed.length)
        f.store.put(path, changed)
        val plan = f.plan(PackageGcCoordinator.Action.SWEEP, id = "sweep")
        assertFalse(plan.complete); assertTrue(plan.blockedReasons.any { "期限与原计划不符" in it })
        assertEquals("ABORTED", f.coordinator().execute(plan, f.store).status)
        assertTrue(f.store.deletes.isEmpty())
    }

    @Test fun sameSizeStateMutationBetweenReadsAbortsBeforeDelete() {
        val f = Fixture(); f.quarantine(); f.now = 1100; f.store.resetCounters()
        val path = "${f.root}/maintenance/gc-state.json"
        f.store.readHook = { readPath, count ->
            if (readPath == path && count == 2) {
                val original = f.store.data.getValue(path).toString(Charsets.UTF_8)
                f.store.put(path, original.replace("\"purgeAfter\":1100", "\"purgeAfter\":1099"))
            }
        }
        val plan = f.plan(PackageGcCoordinator.Action.SWEEP, id = "sweep")
        assertFalse(plan.complete); assertTrue(plan.blockedReasons.any { "同大小" in it })
        assertTrue(f.store.deletes.isEmpty())
    }

    @Test fun reusedQuarantineEntryCannotImpersonateNewOriginPlan() {
        val f = Fixture(); f.quarantine()
        val second = f.plan(id = "q2")
        assertEquals("q1", second.quarantine.single().planId)
        assertEquals("COMMITTED", f.coordinator().execute(second, f.store).status)
        val state = f.state()
        assertEquals(setOf("q1", "q2"), state.completedPlanIds)
        val changed = state.copy(objects = state.objects.map { it.copy(planId = "q2") })
        f.store.put("${f.root}/maintenance/gc-state.json", PackageGcCoordinator.serializeState(changed))
        f.now = 1100
        val plan = f.plan(PackageGcCoordinator.Action.SWEEP, id = "sweep")
        assertFalse(plan.complete); assertTrue(plan.blockedReasons.any { "与原计划不符" in it })
        assertTrue(f.store.deletes.isEmpty())
    }

    @Test fun unprovenRetirementInStateAbortsBeforeDelete() {
        val f = Fixture(); f.quarantine(); f.now = 1100
        val changed = f.state().let { it.copy(retiredSnapshotIds = it.retiredSnapshotIds + "s1") }
        f.store.put("${f.root}/maintenance/gc-state.json", PackageGcCoordinator.serializeState(changed))
        val plan = f.plan(PackageGcCoordinator.Action.SWEEP, id = "sweep")
        assertFalse(plan.complete); assertTrue(plan.blockedReasons.any { "退休状态无已提交计划证明" in it })
        assertTrue(f.store.deletes.isEmpty())
    }

    @Test fun processTerminationAfterFinalDeleteWithPrunedDirectoryResumes() {
        val f = Fixture(); f.quarantine(); f.now = 1100
        f.store.pruneEmptyObjectDirectories = true
        val plan = f.plan(PackageGcCoordinator.Action.SWEEP, id = "sweep")
        val finalPath = plan.purge.single().files.last().path
        try {
            f.coordinator { if (it == "after-delete:$finalPath") throw AssertionError("kill after final delete") }.execute(plan, f.store)
            fail("expected process termination")
        } catch (_: AssertionError) {}
        val interrupted = f.state().objects.single()
        assertEquals("PURGING", interrupted.status); assertEquals(finalPath, interrupted.deletingPath)
        assertFalse("${f.root}/objects/a" in f.store.dirs)
        assertEquals(2, f.store.deletes.size)
        val resumed = f.coordinator().execute(plan, f.store)
        assertEquals(resumed.failures.toString(), "COMMITTED", resumed.status)
        assertEquals(2, f.store.deletes.size); assertEquals(2, f.store.deletes.toSet().size)
        assertEquals("DELETED", f.state().objects.single().status)
        assertTrue(f.plan(PackageGcCoordinator.Action.SWEEP, id = "after").complete)
    }

    @Test fun stableListMissingRegisteredSnapshotAbortsBeforeDelete() {
        val f = Fixture(); f.quarantine(); f.now = 1100
        f.store.listingHook = { path, _, items -> if (path == "${f.root}/snapshots") items?.filter { it.name != "s0.json" } else items }
        val request = f.request().let { it.copy(preview = it.preview.copy(registeredSnapshotIds = setOf("s0"))) }
        val plan = f.plan(PackageGcCoordinator.Action.SWEEP, request, "sweep")
        assertFalse(plan.complete); assertTrue(plan.blockedReasons.any { "登记/保护/退役清单缺失" in it })
        assertTrue(f.store.deletes.isEmpty())
    }

    @Test fun stableListMissingRegisteredVersionAbortsBeforeDelete() {
        val f = Fixture(); val dir = f.history(); f.quarantine(); f.now = 1100
        f.store.listingHook = { path, _, items -> if (path == dir.substringBeforeLast('/')) items?.filter { it.name != dir.substringAfterLast('/') } else items }
        val request = f.request().let { it.copy(preview = it.preview.copy(registeredVersionDirs = setOf(dir))) }
        val plan = f.plan(PackageGcCoordinator.Action.SWEEP, request, "sweep")
        assertFalse(plan.complete); assertTrue(plan.blockedReasons.any { "登记/保护/退役版本目录缺失" in it })
        assertTrue(f.store.deletes.isEmpty())
    }

    @Test fun gcDiagnosticsRemainSafeForAndroidXmlOnParserFailure() {
        val f = Fixture()
        f.store.readHook = { path, _ -> if (path.endsWith("/snapshots/s0.json")) throw IOException("bad manifest \uFFFF\u0001\uD800") }
        val plan = f.plan()
        assertFalse(plan.complete)
        assertTrue(plan.blockedReasons.any { '\uFFFF' in it && '\u0001' in it })
        val result = f.coordinator().execute(plan, f.store).copy(failures = plan.blockedReasons)
        for (text in listOf(plan.renderText(), result.renderText())) {
            assertFalse('\uFFFF' in text); assertFalse('\u0001' in text); assertFalse('\uD800' in text)
            assertTrue('\uFFFD' in text)
        }
        assertTrue(f.store.deletes.isEmpty())
    }

    @Test fun disappearedRequiredDirectoryAbortsBeforeAnyMutation() {
        val f = Fixture()
        f.store.listingHook = { path, _, items -> if (path == "${f.root}/objects/a") null else items }
        val plan = f.plan()
        assertFalse(plan.complete); assertTrue(plan.blockedReasons.any { "目录缺失" in it })
        assertTrue(f.store.writes.isEmpty()); assertTrue(f.store.deletes.isEmpty())
    }

    @Test fun executionEstimateUsesOnlyLocalMetadataAndBoundsQuarantineTraffic() {
        val f = Fixture(); val plan = f.plan()
        val original = f.store.data.mapValues { it.value.copyOf() }
        val reads = f.store.opens.toList(); val listings = f.store.lists.toList()
        val estimate = requireNotNull(plan.executionMetadataEstimate)
        assertEquals(1L, estimate.graphRevalidations); assertEquals(1L, estimate.stateWrites)
        assertTrue(estimate.downloadBytes >= plan.metadataDownloadBytes); assertTrue(estimate.uploadBytes > estimate.journalBytes)
        val report = plan.renderText()
        assertTrue("执行预计元数据正文下载" in report); assertTrue("保守估算" in report)
        assertTrue("保留的全量清单" in report); assertTrue("对象内容下载/上传 0 B" in report)
        assertEquals(reads, f.store.opens); assertEquals(listings, f.store.lists)
        assertEquals(original.keys, f.store.data.keys)
        original.forEach { (path, value) -> assertArrayEquals(value, f.store.data.getValue(path)) }
        assertTrue(f.store.writes.isEmpty()); assertTrue(f.store.deletes.isEmpty())
        val result = f.coordinator().execute(plan, f.store)
        assertEquals("COMMITTED", result.status)
        assertTrue(estimate.uploadBytes >= result.metadataUploadedBytes); assertTrue(estimate.downloadBytes >= result.metadataDownloadedBytes)
        assertTrue(f.store.opens.none { "/objects/" in it })
    }

    @Test fun expiredSweepEstimatesAllGraphRechecksAndCasProgress() {
        val f = Fixture(); val quarantine = f.quarantine()
        val qEstimate = requireNotNull(quarantine.executionMetadataEstimate)
        f.now = 1099
        val early = f.plan(PackageGcCoordinator.Action.SWEEP, id = "early")
        val earlyEstimate = requireNotNull(early.executionMetadataEstimate)
        assertTrue(early.purge.isEmpty()); assertEquals(1L, earlyEstimate.graphRevalidations); assertEquals(1L, earlyEstimate.stateWrites)
        f.now = 1100
        val sweep = f.plan(PackageGcCoordinator.Action.SWEEP, id = "later")
        val estimate = requireNotNull(sweep.executionMetadataEstimate)
        assertEquals(4L, estimate.graphRevalidations); assertEquals(5L, estimate.stateWrites)
        assertTrue(estimate.downloadBytes > earlyEstimate.downloadBytes); assertTrue(estimate.uploadBytes > earlyEstimate.uploadBytes)
        assertTrue(estimate.downloadBytes > qEstimate.downloadBytes); assertTrue(estimate.uploadBytes > qEstimate.uploadBytes)
        val result = f.coordinator().execute(sweep, f.store)
        assertEquals("COMMITTED", result.status)
        assertTrue(estimate.downloadBytes >= result.metadataDownloadedBytes); assertTrue(estimate.uploadBytes >= result.metadataUploadedBytes)
        assertTrue(f.store.opens.none { "/objects/" in it })
    }

    @Test fun moreCandidateObjectsAndPartsIncreaseReadOnlyTrafficEstimate() {
        val small = Fixture(); small.quarantine(); small.now = 1100
        val smallSweep = small.plan(PackageGcCoordinator.Action.SWEEP, id = "sweep")
        val smallEstimate = requireNotNull(smallSweep.executionMetadataEstimate)
        val large = Fixture()
        repeat(4) { index ->
            val id = "extra$index"
            val obj = large.obj(id).copy(totalSize = 80, parts = (0..7).map { FileSnapshotChainUtil.ObjectPart("$id.tar.part.$it", 10) })
            large.addObject(obj); large.addManifest(large.manifest("old$index", index.toLong() + 1, obj, "c".repeat(64)))
        }
        val q = large.plan()
        assertTrue(q.blockedReasons.toString(), q.complete); assertEquals(5, q.quarantine.size)
        assertTrue(requireNotNull(q.executionMetadataEstimate).uploadBytes > requireNotNull(small.plan().executionMetadataEstimate).uploadBytes)
        assertTrue(large.store.writes.isEmpty()); assertTrue(large.store.deletes.isEmpty())
        large.quarantine(); large.now = 1100; large.store.resetCounters()
        val sweep = large.plan(PackageGcCoordinator.Action.SWEEP, id = "sweep")
        val estimate = requireNotNull(sweep.executionMetadataEstimate)
        assertEquals(44L, estimate.graphRevalidations); assertEquals(77L, estimate.stateWrites)
        assertTrue(estimate.downloadBytes > smallEstimate.downloadBytes); assertTrue(estimate.uploadBytes > smallEstimate.uploadBytes)
        assertTrue(large.store.writes.isEmpty()); assertTrue(large.store.deletes.isEmpty()); assertTrue(large.store.opens.none { "/objects/" in it })
    }

    @Test fun retainedFullManifestSizeIsIncludedInExecutionDownloadEstimate() {
        val small = Fixture(false); val smallPlan = small.plan()
        val large = Fixture(false)
        large.addManifest(large.s0.copy(entries = (1..2000).map { large.s0.entries.single().copy(path = "file$it") }))
        large.addManifest(large.s1.copy(entries = (1..2000).map { large.s1.entries.single().copy(path = "file$it") }))
        val largePlan = large.plan()
        assertTrue(largePlan.blockedReasons.toString(), largePlan.complete)
        assertEquals(smallPlan.quarantine.size, largePlan.quarantine.size)
        assertTrue(largePlan.metadataDownloadBytes > smallPlan.metadataDownloadBytes * 10)
        assertTrue(requireNotNull(largePlan.executionMetadataEstimate).downloadBytes > requireNotNull(smallPlan.executionMetadataEstimate).downloadBytes * 10)
        assertTrue(large.store.writes.isEmpty()); assertTrue(large.store.deletes.isEmpty()); assertTrue(large.store.opens.none { "/objects/" in it })
    }

    @Test fun incompleteGraphDoesNotPresentAFalseExecutionEstimate() {
        val f = Fixture(); f.store.put("${f.root}/snapshots/s0.json", "{bad}")
        val plan = f.plan()
        assertFalse(plan.complete); assertNull(plan.executionMetadataEstimate)
        assertTrue("执行元数据流量无法估算" in plan.renderText())
        assertTrue(f.store.writes.isEmpty()); assertTrue(f.store.deletes.isEmpty())
    }

    @Test fun executionEstimateSaturatesInsteadOfOverflowing() {
        val f = Fixture(); val plan = f.plan().copy(metadataDownloadBytes = Long.MAX_VALUE)
        val estimate = requireNotNull(plan.executionMetadataEstimate)
        assertEquals(Long.MAX_VALUE, estimate.downloadBytes); assertTrue(estimate.uploadBytes > 0)
        assertTrue(f.store.writes.isEmpty()); assertTrue(f.store.deletes.isEmpty())
    }
}
