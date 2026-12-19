package com.xayah.core.util

import com.google.gson.JsonObject
import com.google.gson.JsonParser
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.ByteArrayInputStream
import java.io.FilterInputStream
import java.io.IOException
import java.io.InputStream

class PackageMaintenancePreviewTest {
    /** This store cannot mutate anything, and archive content reads are forbidden. */
    private class ReadOnlyStore : PackageMaintenanceReadStore {
        private data class Resource(val size: Long, val open: () -> InputStream)

        private val resources = linkedMapOf<String, Resource>()
        private val directories = linkedSetOf<String>()
        val lists = mutableListOf<Pair<String, Boolean>>()
        val opens = mutableListOf<String>()
        val closes = mutableListOf<String>()
        val bytesRead = mutableMapOf<String, Long>()
        var listing: ((String, Int, List<SnapshotRemoteStore.RemoteEntry>?) -> List<SnapshotRemoteStore.RemoteEntry>?)? = null
        private val listCounts = mutableMapOf<String, Int>()

        private fun norm(path: String) = path.trimEnd('/')
        private fun parent(path: String) = norm(path).substringBeforeLast('/', "")

        fun mkdir(path: String) {
            var current = norm(path)
            while (current.isNotEmpty()) {
                directories += current
                current = parent(current)
            }
        }

        fun put(path: String, text: String) = put(path, text.toByteArray(Charsets.UTF_8))

        fun put(path: String, bytes: ByteArray) = putStream(path, bytes.size.toLong()) { ByteArrayInputStream(bytes) }

        fun putStream(path: String, size: Long, open: () -> InputStream) {
            mkdir(parent(path))
            resources[norm(path)] = Resource(size, open)
        }

        fun remove(path: String) {
            resources.remove(norm(path))
        }

        fun state(): Pair<Map<String, Long>, Set<String>> = resources.mapValues { it.value.size } to directories.toSet()

        override fun listDirectory(path: String, refresh: Boolean): List<SnapshotRemoteStore.RemoteEntry>? {
            val normalized = norm(path)
            lists += normalized to refresh
            val count = listCounts.getOrDefault(normalized, 0) + 1
            listCounts[normalized] = count
            val entries: List<SnapshotRemoteStore.RemoteEntry>? = if (normalized !in directories) null else buildList<SnapshotRemoteStore.RemoteEntry> {
                resources.filterKeys { parent(it) == normalized }.forEach { (name, resource) ->
                    add(SnapshotRemoteStore.RemoteEntry(name.substringAfterLast('/'), resource.size, false))
                }
                directories.filter { it != normalized && parent(it) == normalized }.forEach { name ->
                    add(SnapshotRemoteStore.RemoteEntry(name.substringAfterLast('/'), -1L, true))
                }
            }
            return if (listing == null) entries else listing!!.invoke(normalized, count, entries)
        }

        override fun openMetadata(path: String): InputStream? {
            val normalized = norm(path)
            opens += normalized
            if ("/objects/" in normalized) {
                throw AssertionError("dry-run downloaded an object resource: $normalized")
            }
            val resource = resources[normalized] ?: return null
            return object : FilterInputStream(resource.open()) {
                private var closed = false

                override fun read(): Int = super.read().also { value ->
                    if (value >= 0) bytesRead[normalized] = bytesRead.getOrDefault(normalized, 0L) + 1L
                }

                override fun read(bytes: ByteArray, offset: Int, length: Int): Int =
                    `in`.read(bytes, offset, length).also { count ->
                        if (count > 0) bytesRead[normalized] = bytesRead.getOrDefault(normalized, 0L) + count
                    }

                override fun close() {
                    if (!closed) {
                        closed = true
                        closes += normalized
                    }
                    super.close()
                }
            }
        }
    }

    private class Fixture {
        val store = ReadOnlyStore()
        val root = FileSnapshotChainUtil.packagesRoot(REMOTE, PACKAGE, 0)
        val snapshotDir = "$root/snapshots"
        val objectDir = "$root/objects"
        val headPath = "$root/${FileSnapshotChainUtil.HEAD_FILE_NAME}"

        init {
            store.mkdir(snapshotDir)
            store.mkdir(objectDir)
            store.mkdir("$REMOTE/apps")
        }

        fun addObject(obj: FileSnapshotChainUtil.SnapshotObject) {
            obj.parts.forEach { part -> store.putStream("$objectDir/${obj.objectId}/${part.name}", part.size) { ByteArrayInputStream(byteArrayOf()) } }
            store.put("$objectDir/${obj.objectId}/${obj.archiveName}.md5", "${obj.md5}  ${obj.archiveName}\n")
        }

        fun addManifest(manifest: FileSnapshotChainUtil.SnapshotManifest) {
            store.put("$snapshotDir/${manifest.snapshotId}.json", FileSnapshotChainUtil.serializeManifest(manifest))
        }

        fun head(vararg snapshots: Pair<String, String>) {
            store.put(headPath, FileSnapshotChainUtil.serializeHead(FileSnapshotChainUtil.SnapshotHead(snapshots = mapOf(*snapshots))))
        }

        fun preview(
            keepLatest: Int? = null,
            protected: Set<String> = emptySet(),
            registered: Set<String> = emptySet(),
            registeredVersions: Set<String> = emptySet(),
            capability: PackageMaintenancePreview.Capability = PackageMaintenancePreview.Capability.UNKNOWN,
        ) = PackageMaintenancePreview(store).preview(
            PackageMaintenancePreview.Request(
                remote = REMOTE,
                packageName = PACKAGE,
                keepLatest = keepLatest,
                protectedSnapshotIds = protected,
                registeredSnapshotIds = registered,
                registeredVersionDirs = registeredVersions,
                capability = capability,
            ),
        )
    }

    @Test fun pendingHeadRecordBlocksPreviewEvenWhenBothRefreshListingsOmitIt() {
        val f = Fixture()
        val obj = object0("old")
        f.addObject(obj)
        f.addManifest(manifest("s0", obj))
        f.head("user" to "s0")
        val pendingPath = SnapshotHeadPublicationGuard.recoveryPath(f.headPath)
        f.store.put(pendingPath, "malformed or interrupted recovery record")
        f.store.listing = { _, _, entries -> entries?.filter { it.name != SnapshotHeadPublicationGuard.RECOVERY_FILE_NAME } }
        val before = f.store.state()
        val plan = f.preview(capability = PackageMaintenancePreview.Capability.VERIFIED)
        assertFalse(plan.complete)
        assertTrue(plan.blockedReasons.any { it.contains("head发布恢复记录") })
        assertTrue(f.store.opens.contains(pendingPath))
        assertEquals(before, f.store.state())
    }

    private fun object0(id: String, size: Long = 10L, md5: String = "a".repeat(32)) = FileSnapshotChainUtil.SnapshotObject(
        objectId = id,
        archiveName = "$id.tar",
        md5 = md5,
        totalSize = size,
        parts = listOf(FileSnapshotChainUtil.ObjectPart("$id.tar", size)),
    )

    private fun manifest(
        id: String,
        base: FileSnapshotChainUtil.SnapshotObject,
        parent: String? = null,
        createdAt: Long = 1000L,
        type: String = "user",
        steps: List<FileSnapshotChainUtil.DeltaStep> = emptyList(),
    ) = FileSnapshotChainUtil.SnapshotManifest(
        snapshotId = id,
        dataType = type,
        createdAt = createdAt,
        parentSnapshotId = parent,
        archivePrefix = PACKAGE,
        compressionType = "TAR",
        base = base,
        deltaSteps = steps,
        entries = listOf(FileSnapshotChainUtil.SnapshotEntry(path = "empty", type = FileSnapshotChainUtil.EntryType.DIR)),
    )

    private fun assertBlocked(plan: PackageMaintenancePreview.Plan) {
        assertFalse(plan.complete)
        assertFalse(plan.executionAllowed)
        assertTrue(plan.candidates.isEmpty())
        assertEquals(0L, plan.estimatedReleaseBytes)
        assertTrue(plan.blockedReasons.isNotEmpty())
    }

    /** Produces one large JSON resource without keeping all entry rows in the fixture. */
    private class GeneratedManifestStream(
        prefix: ByteArray,
        private val suffix: ByteArray,
        private val entryCount: Int,
        private val rowAt: (Int) -> String = { row(it) },
    ) : InputStream() {
        private var current: ByteArrayInputStream? = ByteArrayInputStream(prefix)
        private var nextEntry = 0
        private var suffixEmitted = false

        private fun advance(): Boolean {
            current = when {
                nextEntry < entryCount -> {
                    val index = nextEntry++
                    ByteArrayInputStream(((if (index == 0) "" else ",") + rowAt(index)).toByteArray(Charsets.UTF_8))
                }
                !suffixEmitted -> {
                    suffixEmitted = true
                    ByteArrayInputStream(suffix)
                }
                else -> null
            }
            return current != null
        }

        override fun read(): Int {
            while (true) {
                val value = current?.read() ?: return -1
                if (value >= 0) return value
                if (!advance()) return -1
            }
        }

        override fun read(bytes: ByteArray, offset: Int, length: Int): Int {
            if (length == 0) return 0
            var total = 0
            while (total < length) {
                val count = current?.read(bytes, offset + total, length - total) ?: -1
                if (count > 0) total += count else if (!advance()) break
            }
            return if (total == 0) -1 else total
        }

        companion object {
            fun row(index: Int): String = "{\"path\":\"entry${index.toString().padStart(6, '0')}\",\"type\":\"DIR\",\"size\":0,\"mtime\":0,\"mode\":0,\"uid\":-1,\"gid\":-1}"
        }
    }

    @Test
    fun `all visible histories protected snapshots and multiple heads retain shared objects`() {
        val fixture = Fixture()
        val shared = object0("shared")
        val delta = object0("delta", 7)
        val protectedBase = object0("protected_base", 5)
        val deviceBase = object0("device_base", 6)
        listOf(shared, delta, protectedBase, deviceBase).forEach(fixture::addObject)
        fixture.addManifest(manifest("history", shared, createdAt = 1000))
        fixture.addManifest(manifest("current", shared, parent = "history", createdAt = 2000,
            steps = listOf(FileSnapshotChainUtil.DeltaStep(sequence = 1, `object` = delta))))
        fixture.addManifest(manifest("protected", protectedBase, createdAt = 500))
        fixture.addManifest(manifest("device", deviceBase, type = "user_de", createdAt = 1500))
        fixture.head("user" to "current", "user_de" to "device")

        val plan = fixture.preview(protected = setOf("protected"))

        assertTrue(plan.complete)
        assertEquals(setOf("history", "current", "protected", "device"), plan.retainedSnapshotIds)
        assertTrue(plan.retirementSnapshotIds.isEmpty())
        assertTrue(plan.candidates.isEmpty())
        assertEquals(setOf("history", "current"), plan.retainedObjects.single { it.objectId == "shared" }.referencedBy)
        assertEquals(setOf("shared", "delta", "protected_base", "device_base"), plan.retainedObjects.map { it.objectId }.toSet())
    }

    @Test
    fun `keep latest retires only independent old snapshots and previews known unreferenced bytes`() {
        val fixture = Fixture()
        val old = object0("old_base", 12)
        val current = object0("current_base", 20)
        fixture.addObject(old)
        fixture.addObject(current)
        fixture.addManifest(manifest("old", old, createdAt = 1000))
        fixture.addManifest(manifest("current", current, createdAt = 2000))
        fixture.head("user" to "current")
        val originalState = fixture.store.state()

        val plan = fixture.preview(keepLatest = 1)

        assertTrue(plan.complete)
        assertEquals(setOf("current"), plan.retainedSnapshotIds)
        assertEquals(setOf("old"), plan.retirementSnapshotIds)
        assertEquals(setOf("old_base"), plan.candidates.map { it.objectId }.toSet())
        assertTrue(plan.candidates.single().referencedBy.isEmpty())
        assertTrue(plan.estimatedReleaseBytes >= old.totalSize)
        assertEquals(originalState, fixture.store.state())
        assertTrue(fixture.store.opens.none { "/objects/" in it })
        assertFalse(plan.executionAllowed)
        assertTrue(plan.planId.isNotBlank())
        assertTrue(plan.renderText().contains(plan.planId))
    }

    @Test
    fun `unknown object without ownership evidence is retained even with a complete graph`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        fixture.addObject(object0("unregistered_orphan"))
        fixture.addManifest(manifest("current", live))
        fixture.head("user" to "current")

        val plan = fixture.preview()

        assertTrue(plan.complete)
        assertTrue("unregistered_orphan" in plan.unknownObjects)
        assertTrue(plan.candidates.isEmpty())
        assertEquals(0L, plan.estimatedReleaseBytes)
        assertFalse(plan.executionAllowed)
    }

    @Test
    fun `protected snapshot is excluded from retirement and keeps its object`() {
        val fixture = Fixture()
        val old = object0("protected_old")
        val current = object0("current_base")
        fixture.addObject(old)
        fixture.addObject(current)
        fixture.addManifest(manifest("old", old, createdAt = 1000))
        fixture.addManifest(manifest("current", current, createdAt = 2000))
        fixture.head("user" to "current")

        val plan = fixture.preview(keepLatest = 1, protected = setOf("old"))

        assertTrue(plan.complete)
        assertEquals(setOf("old", "current"), plan.retainedSnapshotIds)
        assertTrue(plan.retirementSnapshotIds.isEmpty())
        assertTrue(plan.candidates.isEmpty())
    }

    @Test
    fun `v1 full parent closure overrides unsafe ancestor retirement`() {
        val fixture = Fixture()
        val base = object0("old_base")
        val delta = object0("delta")
        fixture.addObject(base)
        fixture.addObject(delta)
        fixture.addManifest(manifest("old", base, createdAt = 1000))
        fixture.addManifest(manifest("current", base, parent = "old", createdAt = 2000,
            steps = listOf(FileSnapshotChainUtil.DeltaStep(sequence = 1, `object` = delta))))
        fixture.head("user" to "current")

        val plan = fixture.preview(keepLatest = 1)

        assertTrue("old" in plan.retainedSnapshotIds)
        assertTrue("old" !in plan.retirementSnapshotIds)
        assertTrue(plan.candidates.isEmpty())
        assertTrue(plan.retainedObjects.any { it.objectId == "old_base" })
    }

    @Test
    fun `retention count applies separately to each data type and all heads remain roots`() {
        val fixture = Fixture()
        val objects = listOf(object0("u_old"), object0("u_new"), object0("de_old"), object0("de_new"))
        objects.forEach(fixture::addObject)
        fixture.addManifest(manifest("user_old", objects[0], createdAt = 1000))
        fixture.addManifest(manifest("user_new", objects[1], createdAt = 2000))
        fixture.addManifest(manifest("device_old", objects[2], type = "user_de", createdAt = 1000))
        fixture.addManifest(manifest("device_new", objects[3], type = "user_de", createdAt = 2000))
        fixture.head("user" to "user_old", "user_de" to "device_new")

        val plan = fixture.preview(keepLatest = 1)

        assertTrue(plan.complete)
        assertTrue(setOf("user_old", "user_new", "device_new").all { it in plan.retainedSnapshotIds })
        assertEquals(setOf("device_old"), plan.retirementSnapshotIds)
        assertEquals(setOf("de_old"), plan.candidates.map { it.objectId }.toSet())
    }

    @Test
    fun `head with missing manifest blocks the whole plan`() {
        val fixture = Fixture()
        fixture.head("user" to "missing")

        assertBlocked(fixture.preview())
    }

    @Test
    fun `corrupt visible manifest blocks the whole plan even when it is not current`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        fixture.addManifest(manifest("current", live))
        fixture.store.put("${fixture.snapshotDir}/corrupt.json", "{invalid-json")
        fixture.head("user" to "current")

        assertBlocked(fixture.preview(keepLatest = 1))
    }

    @Test
    fun `missing v1 parent blocks the whole plan`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        fixture.addManifest(manifest("current", live, parent = "missing_parent"))
        fixture.head("user" to "current")

        assertBlocked(fixture.preview())
    }

    @Test
    fun `parent cycle blocks the whole plan`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        fixture.addManifest(manifest("one", live, parent = "two"))
        fixture.addManifest(manifest("two", live, parent = "one"))
        fixture.head("user" to "one")

        assertBlocked(fixture.preview())
    }

    @Test
    fun `conflicting definitions for one object id block the whole plan`() {
        val fixture = Fixture()
        val first = object0("shared", md5 = "a".repeat(32))
        val conflicting = first.copy(md5 = "b".repeat(32))
        fixture.addObject(first)
        fixture.addManifest(manifest("one", first, createdAt = 1000))
        fixture.addManifest(manifest("two", conflicting, createdAt = 2000))
        fixture.head("user" to "two")

        assertBlocked(fixture.preview())
    }

    @Test
    fun `inconsistent second directory listing blocks the whole plan`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        fixture.addManifest(manifest("current", live))
        fixture.head("user" to "current")
        fixture.store.listing = { path, count, entries ->
            if (path == fixture.snapshotDir && count >= 2) emptyList() else entries
        }

        assertBlocked(fixture.preview())
        assertTrue(fixture.store.lists.count { it.first == fixture.snapshotDir } >= 2)
    }

    @Test
    fun `remote listing timeout blocks the whole plan without archive reads`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        fixture.addManifest(manifest("current", live))
        fixture.head("user" to "current")
        fixture.store.listing = { path, _, entries ->
            if (path == fixture.objectDir) throw IOException("injected PROPFIND timeout") else entries
        }

        assertBlocked(fixture.preview())
        assertTrue(fixture.store.opens.none { "/objects/" in it })
    }

    @Test
    fun `registered root missing from a stable remote listing blocks the whole plan`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        fixture.addManifest(manifest("current", live))
        fixture.head("user" to "current")

        assertBlocked(fixture.preview(registered = setOf("current", "missing_history")))
    }

    @Test
    fun `wrong referenced part size blocks the whole plan`() {
        val fixture = Fixture()
        val live = object0("live", 10)
        fixture.addObject(live)
        fixture.addManifest(manifest("current", live))
        fixture.head("user" to "current")
        fixture.store.putStream("${fixture.objectDir}/live/live.tar", 9L) { ByteArrayInputStream(byteArrayOf()) }

        assertBlocked(fixture.preview())
    }

    @Test
    fun `missing referenced checksum sidecar blocks the whole plan`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        fixture.addManifest(manifest("current", live))
        fixture.head("user" to "current")
        fixture.store.remove("${fixture.objectDir}/live/live.tar.md5")

        assertBlocked(fixture.preview())
    }

    @Test
    fun `five hundred thousand entry manifest is streamed once and closed`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        val json = FileSnapshotChainUtil.serializeManifest(manifest("large", live).copy(entries = emptyList()))
        val marker = "\"entries\":[]"
        assertTrue(json.contains(marker))
        val prefix = (json.substringBefore(marker) + "\"entries\":[").toByteArray(Charsets.UTF_8)
        val suffix = ("]" + json.substringAfter(marker)).toByteArray(Charsets.UTF_8)
        val count = 500_000
        val size = prefix.size.toLong() + suffix.size + GeneratedManifestStream.row(0).toByteArray(Charsets.UTF_8).size.toLong() * count + count - 1
        val manifestPath = "${fixture.snapshotDir}/large.json"
        fixture.store.putStream(manifestPath, size) { GeneratedManifestStream(prefix, suffix, count) }
        fixture.head("user" to "large")

        val plan = fixture.preview()

        assertTrue(plan.complete)
        assertEquals(setOf("large"), plan.retainedSnapshotIds)
        assertEquals(1, fixture.store.opens.count { it == manifestPath })
        assertEquals(1, fixture.store.closes.count { it == manifestPath })
        assertEquals(size, fixture.store.bytesRead[manifestPath])
        assertEquals(fixture.store.bytesRead.values.sum(), plan.metadataDownloadBytes)
        assertTrue(fixture.store.opens.none { "/objects/" in it })
    }

    @Test
    fun `changing head between graph reads blocks the whole plan`() {
        val fixture = Fixture()
        val first = object0("first")
        val second = object0("second")
        fixture.addObject(first)
        fixture.addObject(second)
        fixture.addManifest(manifest("one", first, createdAt = 1000))
        fixture.addManifest(manifest("two", second, createdAt = 2000))
        val one = FileSnapshotChainUtil.serializeHead(FileSnapshotChainUtil.SnapshotHead(snapshots = mapOf("user" to "one"))).toByteArray(Charsets.UTF_8)
        val two = FileSnapshotChainUtil.serializeHead(FileSnapshotChainUtil.SnapshotHead(snapshots = mapOf("user" to "two"))).toByteArray(Charsets.UTF_8)
        var headReads = 0
        fixture.store.putStream(fixture.headPath, one.size.toLong()) {
            ByteArrayInputStream(if (headReads++ == 0) one else two)
        }

        assertBlocked(fixture.preview(keepLatest = 1))
    }

    @Test
    fun `truncated manifest stream blocks and still closes the resource`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        fixture.addManifest(manifest("current", live))
        fixture.head("user" to "current")
        val path = "${fixture.snapshotDir}/current.json"
        fixture.store.putStream(path, 1000) {
            object : InputStream() {
                private var emitted = false
                override fun read(): Int {
                    if (!emitted) {
                        emitted = true
                        return '{'.code
                    }
                    throw IOException("injected metadata stream timeout")
                }
            }
        }

        assertBlocked(fixture.preview())
        assertEquals(1, fixture.store.closes.count { it == path })
    }

    @Test
    fun `historical version head retains an old snapshot sharing an object with current`() {
        val fixture = Fixture()
        val shared = object0("shared")
        fixture.addObject(shared)
        fixture.addManifest(manifest("old", shared, createdAt = 1000))
        fixture.addManifest(manifest("current", shared, createdAt = 2000))
        fixture.head("user" to "current")
        val version = "$REMOTE/apps/$PACKAGE/user_0@20261218000000"
        fixture.store.put("$version/${FileSnapshotChainUtil.HEAD_FILE_NAME}",
            FileSnapshotChainUtil.serializeHead(FileSnapshotChainUtil.SnapshotHead(snapshots = mapOf("user" to "old"))))

        val plan = fixture.preview(keepLatest = 1)

        assertTrue(plan.complete)
        assertEquals(setOf("old", "current"), plan.retainedSnapshotIds)
        assertTrue(plan.retirementSnapshotIds.isEmpty())
        assertTrue(plan.candidates.isEmpty())
        assertEquals(setOf("old", "current"), plan.retainedObjects.single().referencedBy)
    }

    @Test
    fun `visible legacy version with restore config but no head blocks the whole plan`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        fixture.addManifest(manifest("current", live))
        fixture.head("user" to "current")
        fixture.store.put("$REMOTE/apps/$PACKAGE/user_0@20261218000000/package_restore_config.json",
            "{\"indexInfo\":{\"packageName\":\"$PACKAGE\",\"userId\":0}}")

        assertBlocked(fixture.preview())
    }

    @Test
    fun `catalog registered snapshot missing from stable listing blocks the whole plan`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        fixture.addManifest(manifest("current", live))
        fixture.head("user" to "current")
        fixture.store.put("${fixture.root}/maintenance/catalog.json",
            "{\"schemaVersion\":1,\"registeredSnapshotIds\":[\"current\",\"missing_history\"]}")

        assertBlocked(fixture.preview())
    }

    @Test
    fun `catalog protection keeps the old independent base out of retirement`() {
        val fixture = Fixture()
        val old = object0("old_base")
        val current = object0("current_base")
        fixture.addObject(old)
        fixture.addObject(current)
        fixture.addManifest(manifest("old", old, createdAt = 1000))
        fixture.addManifest(manifest("current", current, createdAt = 2000))
        fixture.head("user" to "current")
        fixture.store.put("${fixture.root}/maintenance/catalog.json",
            "{\"schemaVersion\":1,\"protectedSnapshotIds\":[\"old\"]}")

        val plan = fixture.preview(keepLatest = 1)

        assertTrue(plan.complete)
        assertEquals(setOf("old", "current"), plan.retainedSnapshotIds)
        assertTrue(plan.retirementSnapshotIds.isEmpty())
        assertTrue(plan.candidates.isEmpty())
    }

    @Test
    fun `unknown catalog record blocks the whole plan`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        fixture.addManifest(manifest("current", live))
        fixture.head("user" to "current")
        fixture.store.put("${fixture.root}/maintenance/catalog.json", "{\"schemaVersion\":1,\"futureRecord\":{}}")

        assertBlocked(fixture.preview())
    }

    @Test
    fun `duplicate remote listing entries block the whole plan`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        fixture.addManifest(manifest("current", live))
        fixture.head("user" to "current")
        fixture.store.listing = { path, _, entries ->
            if (path == fixture.snapshotDir) entries!! + entries.first() else entries
        }

        assertBlocked(fixture.preview())
    }

    @Test
    fun `pending catalog object is a strong reference even without a committed snapshot`() {
        val fixture = Fixture()
        val live = object0("live")
        val pending = object0("pending_upload")
        fixture.addObject(live)
        fixture.addObject(pending)
        fixture.addManifest(manifest("current", live))
        fixture.head("user" to "current")
        fixture.store.put("${fixture.root}/maintenance/catalog.json",
            "{\"schemaVersion\":1,\"pendingObjectIds\":[\"pending_upload\"],\"objects\":[${com.google.gson.Gson().toJson(pending)}]}")

        val plan = fixture.preview()

        assertTrue(plan.complete)
        assertTrue(plan.candidates.isEmpty())
        assertTrue(plan.unknownObjects.isEmpty())
        assertTrue(plan.retainedObjects.single { it.objectId == "pending_upload" }.referencedBy.isNotEmpty())
    }

    @Test
    fun `pending object without a catalog definition blocks the whole plan`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        fixture.addManifest(manifest("current", live))
        fixture.head("user" to "current")
        fixture.store.put("${fixture.root}/maintenance/catalog.json", "{\"schemaVersion\":1,\"pendingObjectIds\":[\"missing_definition\"]}")

        assertBlocked(fixture.preview())
    }

    @Test
    fun `registered version missing from otherwise stable app listings blocks the whole plan`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        fixture.addManifest(manifest("current", live))
        fixture.head("user" to "current")

        assertBlocked(fixture.preview(registeredVersions = setOf("$REMOTE/apps/$PACKAGE/user_0@20261218000000")))
    }

    @Test
    fun `unexpected extra file in a known object blocks the whole plan`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        fixture.addManifest(manifest("current", live))
        fixture.head("user" to "current")
        fixture.store.put("${fixture.objectDir}/live/unexpected", "unowned")

        assertBlocked(fixture.preview())
    }

    @Test
    fun `missing object directory listing blocks the whole plan`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        fixture.addManifest(manifest("current", live))
        fixture.head("user" to "current")
        fixture.store.listing = { path, _, entries -> if (path == "${fixture.objectDir}/live") null else entries }

        assertBlocked(fixture.preview())
    }

    @Test
    fun `missing parent in a snapshot proposed for retirement still blocks the whole plan`() {
        val fixture = Fixture()
        val old = object0("old_base")
        val current = object0("current_base")
        fixture.addObject(old)
        fixture.addObject(current)
        fixture.addManifest(manifest("old", old, parent = "missing_parent", createdAt = 1000))
        fixture.addManifest(manifest("current", current, createdAt = 2000))
        fixture.head("user" to "current")

        assertBlocked(fixture.preview(keepLatest = 1))
    }

    @Test
    fun `ordered v1 ancestor ids match the complete three snapshot parent closure`() {
        val fixture = Fixture()
        val base = object0("base")
        val firstDelta = object0("first_delta")
        val secondDelta = object0("second_delta")
        listOf(base, firstDelta, secondDelta).forEach(fixture::addObject)
        val step1 = FileSnapshotChainUtil.DeltaStep(sequence = 1, `object` = firstDelta)
        val step2 = FileSnapshotChainUtil.DeltaStep(sequence = 2, `object` = secondDelta)
        fixture.addManifest(manifest("s0", base, createdAt = 1000).copy(ancestorIds = emptyList()))
        fixture.addManifest(manifest("s1", base, parent = "s0", createdAt = 2000, steps = listOf(step1)).copy(ancestorIds = listOf("s0")))
        fixture.addManifest(manifest("s2", base, parent = "s1", createdAt = 3000, steps = listOf(step1, step2)).copy(ancestorIds = listOf("s0", "s1")))
        fixture.head("user" to "s2")

        val plan = fixture.preview(keepLatest = 1)

        assertTrue(plan.complete)
        assertEquals(setOf("s0", "s1", "s2"), plan.retainedSnapshotIds)
        assertTrue(plan.candidates.isEmpty())
        assertEquals(setOf("s0", "s1", "s2"), plan.retainedObjects.single { it.objectId == "base" }.referencedBy)
    }

    @Test
    fun `valid shape but incorrect ancestor ids block the whole plan`() {
        val fixture = Fixture()
        val base = object0("base")
        val firstDelta = object0("first_delta")
        val secondDelta = object0("second_delta")
        listOf(base, firstDelta, secondDelta).forEach(fixture::addObject)
        val step1 = FileSnapshotChainUtil.DeltaStep(sequence = 1, `object` = firstDelta)
        val step2 = FileSnapshotChainUtil.DeltaStep(sequence = 2, `object` = secondDelta)
        fixture.addManifest(manifest("s0", base, createdAt = 1000))
        fixture.addManifest(manifest("s1", base, parent = "s0", createdAt = 2000, steps = listOf(step1)))
        fixture.addManifest(manifest("s2", base, parent = "s1", createdAt = 3000, steps = listOf(step1, step2)).copy(ancestorIds = listOf("wrong", "s1")))
        fixture.head("user" to "s2")

        assertBlocked(fixture.preview())
    }

    @Test
    fun `recent count excludes catalog retired snapshots before selecting retained versions`() {
        val fixture = Fixture()
        val a = object0("a_base")
        val b = object0("b_base")
        val c = object0("c_base")
        listOf(a, b, c).forEach(fixture::addObject)
        fixture.addManifest(manifest("a", a, createdAt = 3000))
        fixture.addManifest(manifest("b", b, createdAt = 2000))
        fixture.addManifest(manifest("c", c, createdAt = 1000))
        fixture.head("user" to "b")
        fixture.store.put("${fixture.root}/maintenance/catalog.json", "{\"schemaVersion\":1,\"retiredSnapshotIds\":[\"a\"]}")

        val plan = fixture.preview(keepLatest = 2)

        assertTrue(plan.complete)
        assertEquals(setOf("b", "c"), plan.retainedSnapshotIds)
        assertEquals(setOf("a"), plan.retirementSnapshotIds)
        assertEquals(setOf("a_base"), plan.candidates.map { it.objectId }.toSet())
        assertEquals(setOf("b_base", "c_base"), plan.retainedObjects.map { it.objectId }.toSet())
    }

    @Test
    fun `same user version with malformed timestamp cannot hide a head reference`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        fixture.addManifest(manifest("current", live))
        fixture.head("user" to "current")
        fixture.store.put("$REMOTE/apps/$PACKAGE/user_0@bad/${FileSnapshotChainUtil.HEAD_FILE_NAME}",
            FileSnapshotChainUtil.serializeHead(FileSnapshotChainUtil.SnapshotHead(snapshots = mapOf("user" to "current"))))

        assertBlocked(fixture.preview())
    }

    @Test
    fun `same user version listed as a file blocks the whole plan`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        fixture.addManifest(manifest("current", live))
        fixture.head("user" to "current")
        fixture.store.put("$REMOTE/apps/$PACKAGE/user_0", "not a version directory")

        assertBlocked(fixture.preview())
    }

    @Test
    fun `nonempty same user version without metadata cannot be silently skipped`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        fixture.addManifest(manifest("current", live))
        fixture.head("user" to "current")
        fixture.store.put("$REMOTE/apps/$PACKAGE/user_0/archive.tar", "legacy content")

        assertBlocked(fixture.preview())
    }

    @Test
    fun `empty same user version has no reference and permits a read only preview`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        fixture.addManifest(manifest("current", live))
        fixture.head("user" to "current")
        fixture.store.mkdir("$REMOTE/apps/$PACKAGE/user_0@20261218000000")

        val plan = fixture.preview()

        assertTrue(plan.complete)
        assertEquals(setOf("current"), plan.retainedSnapshotIds)
        assertTrue(plan.candidates.isEmpty())
        assertFalse(plan.executionAllowed)
    }

    private fun assertNestedUnknownFieldBlocked(change: (JsonObject) -> Unit) {
        val fixture = Fixture()
        val base = object0("base")
        val delta = object0("delta")
        val obsolete = object0("obsolete")
        listOf(base, delta, obsolete).forEach(fixture::addObject)
        fixture.addManifest(manifest("obsolete", obsolete, createdAt = 500))
        fixture.addManifest(manifest("old", base, createdAt = 1000))
        val step = FileSnapshotChainUtil.DeltaStep(sequence = 1, `object` = delta,
            moves = listOf(FileSnapshotChainUtil.SnapshotMove("a", "b")))
        val json = JsonParser.parseString(FileSnapshotChainUtil.serializeManifest(
            manifest("current", base, parent = "old", createdAt = 2000, steps = listOf(step)))).asJsonObject
        change(json)
        fixture.store.put("${fixture.snapshotDir}/current.json", json.toString())
        fixture.head("user" to "current")

        assertBlocked(fixture.preview(keepLatest = 1))
    }

    @Test
    fun `unknown nested base field blocks the whole schema one plan`() {
        assertNestedUnknownFieldBlocked { it.getAsJsonObject("base").addProperty("extraRef", "obsolete") }
    }

    @Test
    fun `unknown nested part field blocks the whole schema one plan`() {
        assertNestedUnknownFieldBlocked { it.getAsJsonObject("base").getAsJsonArray("parts")[0].asJsonObject.addProperty("extraRef", "obsolete") }
    }

    @Test
    fun `unknown nested delta field blocks the whole schema one plan`() {
        assertNestedUnknownFieldBlocked { it.getAsJsonArray("deltaSteps")[0].asJsonObject.addProperty("extraRef", "obsolete") }
    }

    @Test
    fun `unknown nested move field blocks the whole schema one plan`() {
        assertNestedUnknownFieldBlocked { it.getAsJsonArray("deltaSteps")[0].asJsonObject.getAsJsonArray("moves")[0].asJsonObject.addProperty("extraRef", "obsolete") }
    }

    @Test
    fun `one hundred thousand file entries stream within a bounded JVM without retaining full entries`() {
        val fixture = Fixture()
        val live = object0("live")
        fixture.addObject(live)
        val json = FileSnapshotChainUtil.serializeManifest(manifest("file_rich", live).copy(entries = emptyList()))
        val marker = "\"entries\":[]"
        val directory = "{\"path\":\"files\",\"type\":\"DIR\",\"size\":0,\"mtime\":1,\"mode\":493,\"uid\":10001,\"gid\":10001}"
        val prefix = (json.substringBefore(marker) + "\"entries\":[" + directory + ",").toByteArray(Charsets.UTF_8)
        val suffix = ("]" + json.substringAfter(marker)).toByteArray(Charsets.UTF_8)
        fun fileRow(index: Int) = "{\"path\":\"files/entry${index.toString().padStart(6, '0')}\",\"type\":\"FILE\",\"size\":1,\"mtime\":1,\"mode\":420,\"uid\":10001,\"gid\":10001,\"contentSha256\":\"${"a".repeat(64)}\"}"
        val count = 100_000
        val size = prefix.size.toLong() + suffix.size + fileRow(0).toByteArray(Charsets.UTF_8).size.toLong() * count + count - 1
        val path = "${fixture.snapshotDir}/file_rich.json"
        fixture.store.putStream(path, size) { GeneratedManifestStream(prefix, suffix, count, ::fileRow) }
        fixture.head("user" to "file_rich")

        val plan = fixture.preview()

        assertTrue(plan.complete)
        assertEquals(setOf("file_rich"), plan.retainedSnapshotIds)
        assertEquals(1, fixture.store.opens.count { it == path })
        assertEquals(1, fixture.store.closes.count { it == path })
        assertEquals(size, fixture.store.bytesRead[path])
        assertEquals(fixture.store.bytesRead.values.sum(), plan.metadataDownloadBytes)
        assertTrue(plan.rebase.single().estimatedMetadataUploadBytes > size)
        assertTrue(fixture.store.opens.none { "/objects/" in it })
    }

    @Test
    fun `schema one uid and gid outside Int range block the whole plan`() {
        for (key in listOf("uid", "gid")) {
            for (value in listOf("2147483648", "-2147483649")) {
                val fixture = Fixture()
                val live = object0("live")
                fixture.addObject(live)
                val original = FileSnapshotChainUtil.serializeManifest(manifest("current", live))
                val field = "\"$key\":-1"
                assertTrue(original.contains(field))
                fixture.store.put("${fixture.snapshotDir}/current.json", original.replace(field, "\"$key\":$value"))
                fixture.head("user" to "current")

                val plan = fixture.preview()

                assertFalse("$key=$value exceeded schema one Int metadata", plan.complete)
                assertBlocked(plan)
            }
        }
    }

    @Test
    fun `schema one integers reject exponent and decimal lexical forms`() {
        val replacements = listOf(
            "\"schemaVersion\":1" to "\"schemaVersion\":1e0",
            "\"schemaVersion\":1" to "\"schemaVersion\":1.0",
            "\"createdAt\":1000" to "\"createdAt\":1e3",
            "\"createdAt\":1000" to "\"createdAt\":1000.0",
            "\"size\":10" to "\"size\":1e1",
            "\"size\":10" to "\"size\":10.0",
            "\"uid\":-1" to "\"uid\":1e0",
            "\"gid\":-1" to "\"gid\":-1.0",
        )
        for ((source, replacement) in replacements) {
            val fixture = Fixture()
            val live = object0("live")
            fixture.addObject(live)
            val original = FileSnapshotChainUtil.serializeManifest(manifest("current", live))
            assertTrue("Fixture field is missing: $source", original.contains(source))
            fixture.store.put("${fixture.snapshotDir}/current.json", original.replace(source, replacement))
            fixture.head("user" to "current")

            val plan = fixture.preview()

            assertFalse("Unsafe integer token was accepted: $replacement", plan.complete)
            assertBlocked(plan)
        }
    }

    @Test
    fun `rendered failure replaces invalid XML characters but preserves emoji and newlines`() {
        val fixture = Fixture()
        val diagnostic = "injected \uFFFF \uFFFE \uFDD0 \uD83F\uDFFF \uD800-x-\uDC00 \u0001 emoji 🙂\nnext line"
        fixture.store.listing = { _, _, _ -> throw IOException(diagnostic) }

        val plan = fixture.preview()
        val text = plan.renderText()

        assertBlocked(plan)
        assertFalse(text.contains('\uFFFF'))
        assertFalse(text.contains('\uFFFE'))
        assertFalse(text.contains('\uFDD0'))
        assertFalse(text.contains("\uD83F\uDFFF"))
        assertFalse(text.contains('\uD800'))
        assertFalse(text.contains('\uDC00'))
        assertFalse(text.contains('\u0001'))
        assertTrue(text.contains('\uFFFD'))
        assertTrue(text.contains("emoji 🙂\nnext line"))
    }

    companion object {
        private const val REMOTE = "/isolated"
        private const val PACKAGE = "com.example.app"
    }
}
