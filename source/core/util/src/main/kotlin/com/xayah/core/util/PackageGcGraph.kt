package com.xayah.core.util

import com.google.gson.JsonObject
import java.io.InputStream
import java.io.InputStreamReader
import java.nio.charset.CodingErrorAction
import java.security.MessageDigest

/** Independent full graph: retired metadata is parsed, but it is not an active recovery root. */
internal class PackageGcGraph(private val store: PackageMaintenanceReadStore, private val checkActive: () -> Unit) {
    data class Candidate(val objectId: String, val files: List<PackageGcCoordinator.FileRecord>, val size: Long)
    data class Graph(
        val digest: String, val state: PackageGcCoordinator.State, val stateText: String?,
        val retainedSnapshotIds: Set<String>, val retirementSnapshotIds: Set<String>, val retirementVersionDirs: Set<String>,
        val blockedRetirementIds: Set<String>, val referencedObjectIds: Set<String>,
        val candidates: List<Candidate>, val retainedObjects: List<PackageMaintenancePreview.ObjectDecision>,
        val unknownObjects: Set<String>, val downloadedBytes: Long, val reads: Int,
        val directoriesCompared: Int, val headCount: Int, val protectedSnapshotCount: Int,
    )
    private data class Snapshot(val manifest: FileSnapshotChainUtil.SnapshotManifest, val hash: String)
    private data class Head(val path: String, val snapshots: Map<String, String>, val representations: Map<String, String>, val versionDir: String?)
    private data class Observation(val path: String, val size: Long, val hash: String)
    private val types = setOf("user", "user_de", "data", "obb", "media")

    fun read(request: PackageGcCoordinator.Request, action: PackageGcCoordinator.Action): Graph {
        val r = request.preview
        require(r.keepLatest == null || r.keepLatest > 0)
        require(r.maxSnapshots > 0 && r.maxManifestBytes > 0 && r.maxMetadataBytes > 0)
        val root = FileSnapshotChainUtil.packagesRoot(r.remote, r.packageName, r.userId)
        var downloaded = 0L
        var reads = 0
        val listings = linkedMapOf<String, List<SnapshotRemoteStore.RemoteEntry>?>()
        val observations = linkedMapOf<String, Observation>()
        fun list(path: String, required: Boolean = false): List<SnapshotRemoteStore.RemoteEntry>? {
            checkActive()
            val result = canonical(store.listDirectory(path, true))
            if (required) requireNotNull(result) { "目录缺失：$path" }
            listings[path] = result
            return result
        }
        fun <T> metadata(path: String, size: Long, limit: Long = r.maxManifestBytes, parse: (java.io.Reader) -> T): T {
            require(size >= 0 && size <= limit) { "清单/元数据大小超限：$path" }
            val input = store.openMetadata(path) ?: error("清单/元数据缺失：$path")
            reads++
            var count = 0L
            val md = MessageDigest.getInstance("SHA-256")
            val counted = object : InputStream() {
                override fun read(): Int = input.read().also { if (it >= 0) record(byteArrayOf(it.toByte()), 0, 1) }
                override fun read(b: ByteArray, off: Int, len: Int): Int = input.read(b, off, len).also { if (it > 0) record(b, off, it) }
                fun record(b: ByteArray, off: Int, n: Int) {
                    checkActive(); count = Math.addExact(count, n.toLong()); downloaded = Math.addExact(downloaded, n.toLong())
                    require(count <= size && downloaded <= r.maxMetadataBytes) { "清单截断/资源预算异常：$path" }; md.update(b, off, n)
                }
                override fun close() = input.close()
            }
            val decoder = Charsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT).onUnmappableCharacter(CodingErrorAction.REPORT)
            val value = InputStreamReader(counted, decoder).use(parse)
            require(count == size) { "清单大小与目录不符：$path $count/$size" }
            observations[path] = Observation(path, size, md.digest().joinToString("") { "%02x".format(it) })
            return value
        }
        fun text(path: String, size: Long, limit: Long = r.maxManifestBytes) = metadata(path, size, limit) { it.readText() }
        val rootEntries = list(root, true).orEmpty()
        SnapshotHeadPublicationGuard.requireSettled(store, "$root/${FileSnapshotChainUtil.HEAD_FILE_NAME}")
        val rootHasMaintenance = rootEntries.any { it.name == "maintenance" }
        val maintenanceListed = list("$root/maintenance", rootHasMaintenance)
        require(maintenanceListed == null || rootHasMaintenance) { "根目录列表漏报 maintenance 目录，列表可能截断" }
        val maintenance = maintenanceListed.orEmpty()
        require(maintenance.all { !it.isDirectory && (it.name == "catalog.json" || it.name == PackageRemoteMaintenanceLock.LOCK_FILE_NAME || it.name == "gc-state.json" || it.name.matches(Regex("gc-[A-Za-z0-9._-]{1,128}[.]json")) || it.name.startsWith("rebase-") && it.name.endsWith(".json")) }) { "未知维护记录，完整图中止" }
        val stateEntry = maintenance.singleOrNull { it.name == "gc-state.json" }
        val stateText = stateEntry?.let { text("$root/maintenance/${it.name}", it.size, PackageGcCoordinator.MAX_GC_STATE_BYTES) }
        val state = stateText?.let(PackageGcCoordinator::parseState) ?: PackageGcCoordinator.State(scope = root)
        require(state.scope == root)
        val gcJournals = maintenance.filter { it.name.startsWith("gc-") && it.name != "gc-state.json" }.map { entry ->
            val journal = PackageGcCoordinator.parseJournal(text("$root/maintenance/${entry.name}", entry.size, PackageGcCoordinator.MAX_GC_STATE_BYTES))
            require(journal.scope == root && entry.name == "gc-${journal.planId}.json") { "GC 计划作用域/ID冲突" }
            journal
        }
        require((state.completedPlanIds + state.objects.map { it.planId }).all { id -> gcJournals.any { it.planId == id } }) { "GC 状态缺对应不可变计划" }
        val completedQuarantines = gcJournals.filter { it.action == "QUARANTINE" && it.planId in state.completedPlanIds }
        require(state.retiredSnapshotIds.all { id -> completedQuarantines.any { id in it.retirementSnapshotIds } } &&
            state.retiredVersionDirs.all { dir -> completedQuarantines.any { dir in it.retirementVersionDirs } }) { "退休状态无已提交计划证明" }
        require(state.protectedSnapshotIds.all { id -> completedQuarantines.any { id in it.protectedSnapshotIds } } &&
            state.protectedVersionDirs.all { dir -> completedQuarantines.any { dir in it.protectedVersionDirs } }) { "保护状态无已提交计划证明" }
        fun sameIdentity(a: PackageGcCoordinator.ObjectRecord, b: PackageGcCoordinator.ObjectRecord) =
            a.objectId == b.objectId && a.files == b.files && a.size == b.size && a.markedAt == b.markedAt && a.purgeAfter == b.purgeAfter && a.planId == b.planId
        for (record in state.objects) {
            val origin = completedQuarantines.singleOrNull { it.planId == record.planId } ?: error("隔离标记无已提交原计划：${record.objectId}")
            require(origin.quarantine.any { it.objectId == record.objectId && it.files == record.files && it.size == record.size && it.planId == record.planId } &&
                record.markedAt >= origin.createdAt && record.purgeAfter == Math.addExact(record.markedAt, origin.graceMillis)) { "隔离标记对象/期限与原计划不符：${record.objectId}" }
            if (record.status != "QUARANTINED") require(gcJournals.any { j -> j.action == "SWEEP" && j.createdAt >= record.purgeAfter && j.purge.any { sameIdentity(it, record) } }) { "永久删除意图无过期清理计划：${record.objectId}" }
        }
        val rebase = maintenance.filter { it.name.startsWith("rebase-") }.map { entry ->
            val j = PackageRebaseCoordinator(store).parseJournal(text("$root/maintenance/${entry.name}", entry.size))
            require(j.scope == root && entry.name == "rebase-${j.planId}-${j.state.lowercase()}.json")
            j
        }
        val finishedRebases = rebase.filter { it.state in setOf("COMMITTED", "ROLLED_BACK") }.map { it.planId }.toSet()
        val pendingRebases = rebase.filter { it.planId !in finishedRebases }
        val snapshots = linkedMapOf<String, Snapshot>()
        val knownObjects = linkedMapOf<String, FileSnapshotChainUtil.SnapshotObject>()
        fun define(obj: FileSnapshotChainUtil.SnapshotObject) {
            require(knownObjects.putIfAbsent(obj.objectId, obj).let { it == null || it == obj }) { "对象定义冲突：${obj.objectId}" }
        }
        val manifestEntries = list("$root/snapshots", true).orEmpty()
        require(manifestEntries.size <= r.maxSnapshots)
        for (entry in manifestEntries) {
            require(!entry.isDirectory && entry.name.endsWith(".json")) { "未知清单项：${entry.name}" }
            val id = entry.name.removeSuffix(".json")
            val path = "$root/${FileSnapshotChainUtil.snapshotRelativePath(id)}"
            val m = metadata(path, entry.size) { PackageMaintenanceManifestReader.read(it).manifest }
            require(m.snapshotId == id && m.archivePrefix == r.packageName && m.dataType in types) { "清单身份不符：$path" }
            snapshots[id] = Snapshot(m, observations.getValue(path).hash)
            define(m.base); m.deltaSteps.mapNotNull { it.`object` }.forEach(::define)
        }
        val catalogs = linkedMapOf<String, Pair<PackageLogicalSnapshot.MemberCatalog, Observation>>()
        val catalogEntries = list("$root/members").orEmpty()
        for (entry in catalogEntries) {
            require(!entry.isDirectory && entry.name.matches(Regex("[A-Za-z0-9._-]{1,128}-[a-f0-9]{64}[.]json"))) { "未知成员目录项" }
            val path = "$root/members/${entry.name}"
            val value = metadata(path, entry.size) { PackageLogicalSnapshot.readCatalog(it) ?: error("成员目录损坏：$path") }
            catalogs["members/${entry.name}"] = value to observations.getValue(path)
        }
        val logical = linkedMapOf<String, PackageLogicalSnapshot.Manifest>()
        val orphanRepresentations = linkedSetOf<String>()
        val representationEntries = list("$root/representations").orEmpty()
        require(representationEntries.size <= r.maxSnapshots * 2 && representationEntries.all { !it.isDirectory && (it.name.endsWith(".json") || it.name.endsWith(".sha256")) }) { "未知表示目录项" }
        for (entry in representationEntries.filter { it.name.endsWith(".json") }) {
            val rep = entry.name.removeSuffix(".json")
            val path = "$root/representations/${entry.name}"
            val m = metadata(path, entry.size) { PackageLogicalSnapshot.readManifest(it) ?: error("逻辑清单损坏：$path") }
            require(m.representationId == rep && m.archivePrefix == r.packageName && m.dataType in types) { "逻辑清单身份不符" }
            val checksum = representationEntries.singleOrNull { it.name == "$rep.sha256" }
            val matchingPending = pendingRebases.flatMap { it.documents }.any { it.path == path && it.size == entry.size && it.sha256 == observations.getValue(path).hash }
            if (checksum == null && matchingPending) orphanRepresentations += rep
            else {
                requireNotNull(checksum) { "逻辑清单校验缺失：$rep" }
                require(text("$root/representations/${checksum.name}", checksum.size, 1024) == "${observations.getValue(path).hash}  $rep.json\n") { "逻辑清单SHA不符：$rep" }
                PackageLogicalSnapshot.replayPlan(m) { ref ->
                    val c = catalogs[ref.path] ?: error("引用成员目录缺失：${ref.path}")
                    require(c.second.size == ref.size && c.second.hash == ref.sha256) { "引用成员目录大小/哈希不符" }; c.first
                }
            }
            logical[rep] = m; m.objects.forEach(::define)
        }
        require(representationEntries.filter { it.name.endsWith(".sha256") }.all { it.name.removeSuffix(".sha256") in logical }) { "校验文件无对应逻辑清单" }
        val allIds = snapshots.keys + logical.values.map { it.snapshotId }
        require(allIds.isNotEmpty()) { "清单为空，无法证明归属" }
        val heads = mutableListOf<Head>()
        fun head(path: String, entry: SnapshotRemoteStore.RemoteEntry, versionDir: String? = null) {
            SnapshotHeadPublicationGuard.requireSettled(store, path)
            require(!entry.isDirectory)
            val j = metadata(path, entry.size, 4L * 1024 * 1024, PackageMaintenanceManifestReader::json)
            require(j.keySet().all { it in setOf("schemaVersion", "snapshots", "representations") })
            val h = FileSnapshotChainUtil.parseHead(j.toString()) ?: error("head损坏：$path")
            require(h.snapshots.keys.all { it in types } && h.snapshots.values.all { it in allIds }) { "head引用缺失/类型不符" }
            h.snapshots.forEach { (type, sid) ->
                val rep = h.representations[type]
                if (rep == null) require(snapshots[sid]?.manifest?.dataType == type) { "head v1类型不符" }
                else require(logical[rep]?.let { it.snapshotId == sid && it.dataType == type } == true && rep !in orphanRepresentations) { "head引用未验证/缺失逻辑表示" }
            }
            heads += Head(path, h.snapshots, h.representations, versionDir)
        }
        val global = rootEntries.singleOrNull { it.name == FileSnapshotChainUtil.HEAD_FILE_NAME } ?: error("全局head缺失")
        head("$root/${global.name}", global)
        var catalogProtected = emptySet<String>()
        var catalogPending = emptySet<String>()
        var catalogRetired = emptySet<String>()
        var catalogVersions = emptySet<String>()
        var catalogRegistered = emptySet<String>()
        var pendingObjectIds = pendingRebases.flatMap { it.objectIds }.toSet()
        maintenance.singleOrNull { it.name == "catalog.json" }?.let { entry ->
            val j = metadata("$root/maintenance/catalog.json", entry.size, 64L * 1024 * 1024, PackageMaintenanceManifestReader::json)
            val rr = PackageMaintenanceManifestReader
            require(rr.integer(j, "schemaVersion") == 1L && (rr.optionalInteger(j, "generation") ?: 0L) >= 0)
            require(j.keySet().all { it in setOf("schemaVersion", "generation", "registeredSnapshotIds", "protectedSnapshotIds", "pendingSnapshotIds", "retiredSnapshotIds", "registeredVersionDirs", "objects", "pendingObjectIds") })
            catalogProtected = strings(j, "protectedSnapshotIds"); catalogPending = strings(j, "pendingSnapshotIds")
            catalogRetired = strings(j, "retiredSnapshotIds"); catalogVersions = strings(j, "registeredVersionDirs"); catalogRegistered = strings(j, "registeredSnapshotIds")
            pendingObjectIds += strings(j, "pendingObjectIds")
            j["objects"]?.let { a -> require(a.isJsonArray); a.asJsonArray.forEach { e -> define(objectDefinition(e.asJsonObject, r.packageName)) } }
        }
        val versionDirs = linkedSetOf<String>()
        val apps = "${r.remote.trimEnd('/')}/apps"
        val appsListed = list(apps).orEmpty()
        var sawExactPackageDir = false
        for (app in appsListed) {
            if (app.name != r.packageName && !app.name.endsWith("_${r.packageName}")) continue
            if (app.name == r.packageName) sawExactPackageDir = true
            require(app.isDirectory)
            val appDir = "$apps/${app.name}"
            val user = "user_${r.userId}"
            val appVersions = list(appDir, true).orEmpty()
            var sawCurrentUserDir = false
            for (version in appVersions) {
                if (version.name != user && !version.name.startsWith("$user@")) continue
                if (version.name == user) sawCurrentUserDir = true
                require(version.isDirectory && (version.name == user || version.name.matches(Regex("$user@[0-9]+")))) { "历史版本目录异常" }
                val dir = "$appDir/${version.name}"
                versionDirs += dir
                val entries = list(dir, true).orEmpty()
                SnapshotHeadPublicationGuard.requireSettled(store, "$dir/${FileSnapshotChainUtil.HEAD_FILE_NAME}")
                entries.singleOrNull { it.name == "package_restore_config.json" }?.let { config ->
                    require(!config.isDirectory)
                    val j = metadata("$dir/${config.name}", config.size, 4L * 1024 * 1024, PackageMaintenanceManifestReader::json)
                    val index = j.getAsJsonObject("indexInfo") ?: error("版本config缺indexInfo")
                    require(PackageMaintenanceManifestReader.string(index, "packageName") == r.packageName && PackageMaintenanceManifestReader.integer(index, "userId") == r.userId.toLong())
                }
                val h = entries.singleOrNull { it.name == FileSnapshotChainUtil.HEAD_FILE_NAME }
                require(entries.isEmpty() || h != null) { "历史版本缺head：$dir" }
                if (h != null) head("$dir/${h.name}", h, dir)
            }
            if (!sawCurrentUserDir) {
                require(list("$appDir/$user") == null) { "应用版本目录列表漏报 $user，列表可能截断，零删除" }
            }
        }
        if (!sawExactPackageDir) {
            require(list("$apps/${r.packageName}") == null) { "apps 目录列表漏报 ${r.packageName}，列表可能截断，零删除" }
        }
        val normalizedVersionDirs = versionDirs.map { it.trim('/') }.toSet()
        val protectedIds = r.protectedSnapshotIds + state.protectedSnapshotIds + catalogProtected + catalogPending + pendingRebases.flatMap { it.snapshotIds }
        val protectedVersions = request.protectedVersionDirs + state.protectedVersionDirs
        require((r.registeredVersionDirs + catalogVersions + state.retiredVersionDirs + protectedVersions).all { it.trim('/') in normalizedVersionDirs }) { "登记/保护/退役版本目录缺失" }
        require((r.registeredSnapshotIds + catalogRegistered + protectedIds + catalogRetired + state.retiredSnapshotIds).all { it in allIds }) { "登记/保护/退役清单缺失" }
        fun legacyClosure(roots: Set<String>): Set<String> {
            val kept = linkedSetOf<String>()
            for (start in roots) {
                var current: String? = start; val seen = linkedSetOf<String>()
                while (current != null) {
                    require(seen.add(current)) { "v1父链循环：$current" }
                    val m = snapshots[current]?.manifest ?: error("v1父清单缺失：$current")
                    kept += current
                    val p = m.parentSnapshotId?.let { snapshots[it]?.manifest ?: error("v1父清单缺失：$it") }
                    if (p == null) require(m.deltaSteps.isEmpty()) else require(m.dataType == p.dataType && m.compressionType == p.compressionType && m.base == p.base && m.deltaSteps.size == p.deltaSteps.size + 1 && m.deltaSteps.dropLast(1) == p.deltaSteps)
                    current = m.parentSnapshotId
                }
                snapshots.getValue(start).manifest.ancestorIds?.let {
                    require(it == seen.toList().drop(1).reversed()) { "v1 ancestors不一致：$start" }
                }
            }
            return kept
        }
        legacyClosure(snapshots.keys) // Parse and validate retired records too, never silently skip corruption.
        val logicalById = logical.filterKeys { it !in orphanRepresentations }.values.groupBy { it.snapshotId }
        fun type(id: String) = snapshots[id]?.manifest?.dataType ?: logicalById.getValue(id).first().dataType
        fun time(id: String) = snapshots[id]?.manifest?.createdAt ?: logicalById.getValue(id).first().createdAt
        logicalById.forEach { (id, ms) -> require(ms.all { it.dataType == type(id) && it.createdAt == time(id) }) { "同逻辑ID表示身份冲突" } }
        val previouslyRetired = (state.retiredSnapshotIds + catalogRetired) - protectedIds
        val active = allIds - previouslyRetired
        val policy = if (action == PackageGcCoordinator.Action.SWEEP || r.keepLatest == null) active else active.groupBy(::type).values.flatMap { group -> group.sortedWith(compareByDescending<String>(::time).thenBy { it }).take(r.keepLatest) }.toSet()
        val currentHeads = heads.filter { it.versionDir == null || '@' !in it.versionDir.substringAfterLast('/') }
        val initialRoots = policy + protectedIds + currentHeads.flatMap { it.snapshots.values }
        val retiredVersions = if (action == PackageGcCoordinator.Action.QUARANTINE && r.keepLatest != null)
            state.retiredVersionDirs + heads.filter { h -> h.versionDir != null && '@' in h.versionDir.substringAfterLast('/') && h.snapshots.values.none { it in initialRoots } }.mapNotNull { it.versionDir }
        else state.retiredVersionDirs
        val finalRetiredVersions = retiredVersions.filter { dir -> dir !in protectedVersions && heads.filter { it.versionDir == dir }.none { h -> h.snapshots.values.any { it in protectedIds } } }.toSet()
        val activeHeads = heads.filter { it.versionDir !in finalRetiredVersions }
        val allRoots = policy + protectedIds + activeHeads.flatMap { it.snapshots.values }
        val legacyRoots = activeHeads.flatMap { h -> h.snapshots.filterKeys { it !in h.representations }.values }.toMutableSet()
        // A bare protected logical ID conservatively protects its v1 representation as well.
        legacyRoots += protectedIds.filter { it in snapshots }
        for (id in allRoots) if (id !in logicalById) legacyRoots += id
        val retainedLegacy = legacyClosure(legacyRoots)
        val retainedIds = allRoots + retainedLegacy
        val retainedRepresentations = activeHeads.flatMap { it.representations.values }.toMutableSet()
        for (id in allRoots) retainedRepresentations += logicalById[id].orEmpty().map { it.representationId }
        val desiredRetired = (previouslyRetired + (allIds - policy)) - retainedIds
        val blockedRetired = (previouslyRetired + (allIds - policy)).intersect(retainedIds)
        val refs = knownObjects.keys.associateWith { linkedSetOf<String>() }
        retainedLegacy.forEach { id -> FileSnapshotChainUtil.chainObjectIds(snapshots.getValue(id).manifest).forEach { refs.getValue(it).add(id) } }
        retainedRepresentations.forEach { rep ->
            val m = logical[rep] ?: error("保留表示缺失：$rep")
            // replayPlan validates every object/catalog needed by the real restore path.
            PackageLogicalSnapshot.replayPlan(m) { catalogs[it.path]?.first }
            m.objects.forEach { refs.getValue(it.objectId).add("${m.snapshotId}/$rep") }
        }
        pendingObjectIds.forEach { id -> require(id in refs) { "未完成事务对象归属缺失：$id" }; refs.getValue(id).add("未完成事务") }
        val objectEntries = list("$root/objects", true).orEmpty()
        require(objectEntries.all { it.isDirectory }) { "objects根未知文件" }
        val available = objectEntries.map { it.name }.toSet()
        val records = state.objects.associateBy { it.objectId }
        val candidates = mutableListOf<Candidate>()
        val retainedObjects = mutableListOf<PackageMaintenancePreview.ObjectDecision>()
        val normalizedObjects = linkedMapOf<String, List<SnapshotRemoteStore.RemoteEntry>>()
        for ((id, obj) in knownObjects) {
            val ref = refs.getValue(id)
            val record = records[id]
            val expectedNames = obj.parts.map { it.name }.toSet() + "${obj.archiveName}.md5"
            val dir = "$root/objects/$id"
            val files = if (id in available) list(dir, true).orEmpty() else {
                val recordedMissing = record?.let { it.deletedFiles + listOfNotNull(it.deletingPath) }.orEmpty()
                require(ref.isEmpty() && record != null && record.status in setOf("PURGING", "DELETED") && expectedNames.all { "$dir/$it" in recordedMissing }) { "对象目录缺失：$id" }
                val absent = list(dir)
                require(absent.isNullOrEmpty()) { "对象目录未列出但子项仍存在：$id" }; emptyList()
            }
            require(files.none { it.isDirectory } && files.map { it.name }.all { it in expectedNames }) { "对象分卷/校验集合异常：$id" }
            val actual = files.associateBy { it.name }
            val missing = expectedNames - actual.keys
            if (ref.isNotEmpty()) require(missing.isEmpty()) { "保留对象分卷/校验缺失：$id" }
            else if (missing.isNotEmpty()) require(record != null && record.status in setOf("PURGING", "DELETED") && missing.all { n -> "$dir/$n" in record.deletedFiles || "$dir/$n" == record.deletingPath }) { "未登记的对象缺项：$id" }
            obj.parts.forEach { p -> actual[p.name]?.let { require(it.size == p.size) { "分卷大小不符：$id/${p.name}" } } }
            val md5Name = "${obj.archiveName}.md5"
            actual[md5Name]?.let { require(it.size > 0) { "对象校验文件为空：$id" } }
            val completeFiles = expectedNames.sorted().map { n ->
                val size = actual[n]?.size ?: record?.files?.singleOrNull { it.path == "$dir/$n" }?.size ?: error("缺项无原大小：$id/$n")
                PackageGcCoordinator.FileRecord("$dir/$n", size, if (n == md5Name) "校验" else "分卷")
            }
            if (record != null) require(record.files == completeFiles && record.size == completeFiles.sumOf { it.size }) { "已隔离对象定义/布局变化：$id" }
            normalizedObjects[dir] = completeFiles.map { SnapshotRemoteStore.RemoteEntry(it.path.substringAfterLast('/'), it.size, false) }
            if (ref.isEmpty()) candidates += Candidate(id, completeFiles, completeFiles.fold(0L) { s, f -> Math.addExact(s, f.size) })
            else retainedObjects += PackageMaintenancePreview.ObjectDecision(id, completeFiles.map { PackageMaintenancePreview.FileDecision(it.path, it.size, it.kind) }, completeFiles.sumOf { it.size }, ref, "保留清单/head/历史/保护/未完成事务引用")
        }
        // Unknown object IDs are never attributed by filename/time and never candidates, but enumerate them too.
        (available - knownObjects.keys).forEach { list("$root/objects/$it", true) }
        for ((path, previous) in listings) require(canonical(store.listDirectory(path, true)) == previous) { "两次 Refresh 列表不一致/中断：$path" }
        val initialObservations = observations.values.toList()
        for (o in initialObservations) {
            metadata(o.path, o.size) { reader -> val buffer = CharArray(8192); while (reader.read(buffer) >= 0) checkActive() }
            require(observations.getValue(o.path).hash == o.hash) { "同大小清单/head/维护记录内容变化：${o.path}" }
        }
        val structuralMetadata = observations.filterKeys { !it.substringAfterLast('/').startsWith("gc-") }.toSortedMap()
        heads.forEach { SnapshotHeadPublicationGuard.requireSettled(store, it.path) }
        val structuralLists = listings.mapValues { (path, entries) ->
            if (path == root) entries?.filter { it.name != "maintenance" }
            else if (path == "$root/maintenance") entries.orEmpty().filter { !it.name.startsWith("gc-") }
            else if (path == "$root/objects") (entries.orEmpty().filter { it.name !in knownObjects } + knownObjects.keys.map { SnapshotRemoteStore.RemoteEntry(it, -1, true) }).sortedBy { it.name }
            else normalizedObjects[path] ?: entries
        }.toSortedMap()
        val digest = PackageGcCoordinator.hash(root + structuralMetadata.toString() + structuralLists.toString() +
            knownObjects.toSortedMap().toString() + retainedIds.sorted().toString() + retainedRepresentations.sorted().toString() +
            desiredRetired.sorted().toString() + finalRetiredVersions.sorted().toString() + protectedIds.sorted().toString() + protectedVersions.sorted().toString())
        return Graph(digest, state, stateText, retainedIds, desiredRetired, finalRetiredVersions, blockedRetired,
            refs.filterValues { it.isNotEmpty() }.keys, candidates, retainedObjects, available - knownObjects.keys,
            downloaded, reads, listings.size, heads.size, protectedIds.size)
    }

    private fun canonical(entries: List<SnapshotRemoteStore.RemoteEntry>?): List<SnapshotRemoteStore.RemoteEntry>? = entries?.map {
        require('/' !in it.name && FileSnapshotChainUtil.isSafeRelativePath(it.name) && (it.isDirectory || it.size >= 0)) { "目录项无效" }
        it.copy(size = if (it.isDirectory) -1 else it.size)
    }?.sortedBy { it.name }?.also { require(it.map { e -> e.name }.toSet().size == it.size) { "重复目录项" } }
    private fun strings(json: JsonObject, key: String): Set<String> {
        val a = json[key] ?: return emptySet(); require(a.isJsonArray)
        val result = a.asJsonArray.map { require(it.isJsonPrimitive && it.asJsonPrimitive.isString); it.asString }
        require(result.size == result.toSet().size); return result.toSet()
    }
    private fun objectDefinition(j: JsonObject, pkg: String): FileSnapshotChainUtil.SnapshotObject {
        val r = PackageMaintenanceManifestReader; r.validateObjectFields(j)
        val obj = FileSnapshotChainUtil.SnapshotObject(r.string(j, "objectId"), r.string(j, "archiveName"), r.string(j, "md5"), r.integer(j, "totalSize"),
            j.getAsJsonArray("parts").map { FileSnapshotChainUtil.ObjectPart(r.string(it.asJsonObject, "name"), r.integer(it.asJsonObject, "size")) })
        val envelope = FileSnapshotChainUtil.SnapshotManifest(snapshotId = "gc-object-validation", dataType = "user", createdAt = 1, archivePrefix = pkg,
            compressionType = when { obj.archiveName.endsWith(".tar.zst") -> "ZSTD"; obj.archiveName.endsWith(".tar.lz4") -> "LZ4"; else -> "TAR" }, base = obj)
        require(FileSnapshotChainUtil.validateManifest(envelope).ok); return obj
    }
}
