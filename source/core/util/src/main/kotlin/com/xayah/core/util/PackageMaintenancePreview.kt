package com.xayah.core.util

import com.google.gson.JsonObject
import kotlinx.coroutines.CancellationException
import java.io.InputStream
import java.io.InputStreamReader
import java.nio.charset.CodingErrorAction
import java.security.MessageDigest
import java.util.UUID

/** Read-only packages graph and retention preview. This class has no execution/deletion entry point. */
class PackageMaintenancePreview(
    private val store: PackageMaintenanceReadStore,
    private val checkActive: () -> Unit = {},
) {
    enum class Capability { UNKNOWN, VERIFIED }
    data class Request(
        val remote: String,
        val packageName: String,
        val userId: Int = 0,
        val keepLatest: Int? = null,
        val protectedSnapshotIds: Set<String> = emptySet(),
        val registeredSnapshotIds: Set<String> = emptySet(),
        val registeredVersionDirs: Set<String> = emptySet(),
        val capability: Capability = Capability.UNKNOWN,
        val triggerReason: String = "手动预览",
        val maxManifestBytes: Long = 512L * 1024 * 1024,
        val maxMetadataBytes: Long = 8L * 1024 * 1024 * 1024,
        val maxSnapshots: Int = 10_000,
    )
    data class FileDecision(val path: String, val size: Long, val kind: String)
    data class ObjectDecision(
        val objectId: String, val files: List<FileDecision>, val size: Long,
        val referencedBy: Set<String>, val reason: String,
    )
    data class RebaseEstimate(
        val snapshotId: String, val dataType: String, val representationId: String,
        val sourceObjectIds: Set<String>, val estimatedMetadataUploadBytes: Long,
    )
    data class Plan(
        val planId: String, val triggerReason: String, val scope: String,
        val complete: Boolean, val retainedSnapshotIds: Set<String>, val retirementSnapshotIds: Set<String>,
        val blockedRetirementSnapshotIds: Set<String>, val retainedObjects: List<ObjectDecision>,
        val candidates: List<ObjectDecision>, val unknownObjects: Set<String>, val blockedReasons: List<String>,
        val metadataDownloadBytes: Long, val metadataReads: Int, val directoriesCompared: Int,
        val headCount: Int, val protectedSnapshotCount: Int, val graphDigest: String,
        val rebase: List<RebaseEstimate>, val executionAllowed: Boolean = false,
        val orphanRepresentations: Set<String> = emptySet(),
    ) {
        val estimatedReleaseBytes: Long get() = candidates.fold(0L) { sum, obj -> Math.addExact(sum, obj.size) }
        fun renderText(): String = buildString {
            appendLine("实验维护 dry-run：只读预览，未执行合并、退役、隔离或删除")
            appendLine("触发原因：$triggerReason")
            appendLine("计划 ID：$planId")
            appendLine("作用域：$scope")
            appendLine("引用图：${if (complete) "结构与引用对账完整" else "不完整，整批中止"}；摘要：$graphDigest")
            appendLine("引用快照 ${retainedSnapshotIds.size}；head $headCount；保护根 $protectedSnapshotCount；双列表目录 $directoriesCompared")
            appendLine("保留对象 ${retainedObjects.size}；候选 ${candidates.size}；未知归属 ${unknownObjects.size}")
            appendLine("事务登记的未提交表示保留 ${orphanRepresentations.size}；不作为已提交快照，不生成删除候选")
            orphanRepresentations.sorted().forEach { appendLine("未提交表示保留：$it；旧链仍受事务根保护") }
            appendLine("拟退役快照 ${retirementSnapshotIds.size}；父链/版本/保护阻挡 ${blockedRetirementSnapshotIds.size}")
            appendLine("元数据 GET $metadataReads 次 / $metadataDownloadBytes B；预计释放 $estimatedReleaseBytes B（估算，宽限后复核）")
            appendLine("对象内容下载 0 B；对象上传 0 B；移动/复制/隔离/删除 0；清单压缩未启用")
            appendLine("GC执行入口：锁定；逻辑rebase须另建计划、隔离能力核验和二次确认；Refresh仅记录请求")
            appendLine("此图是只读观察结果：同尺寸清单变更未作第二次内容校验；后续执行必须重新建图并逐项复核")
            rebase.forEach {
                appendLine("逻辑合并 ${it.dataType}/${it.snapshotId} → ${it.representationId}；复用对象上界 ${it.sourceObjectIds.size}；新元数据约 ${it.estimatedMetadataUploadBytes} B（估算）")
            }
            if (rebase.isNotEmpty()) appendLine("这里按现有链引用保守估算；独立逻辑合并计划列出实际新表示与元数据字节，不预先释放链内对象")
            retirementSnapshotIds.sorted().forEach { appendLine("拟退役：$it（仅预览，尚未确认/写入）") }
            blockedRetirementSnapshotIds.sorted().forEach { appendLine("退役阻挡：$it，仍被保留父链/版本/保护引用") }
            retainedObjects.forEach { appendLine("保留 ${it.objectId} / ${it.size} B：${it.referencedBy.sorted().joinToString()}") }
            candidates.forEach { obj ->
                appendLine("候选 ${obj.objectId} / ${obj.size} B：${obj.reason}")
                obj.files.forEach { appendLine("  ${it.path} / ${it.size} B / ${it.kind}") }
            }
            unknownObjects.sorted().forEach { appendLine("未知归属保留：$it") }
            blockedReasons.forEach { appendLine("阻断/限制：$it") }
        }.let(::safeReportText)
    }

    companion object {
        /** Parser diagnostics can contain U+FFFF at EOF; keep reports safe for Android accessibility/XML. */
        internal fun safeReportText(value: String): String = buildString {
            var index = 0
            while (index < value.length) {
                val codePoint = Character.codePointAt(value, index)
                val invalid = (codePoint < 0x20 && codePoint != 9 && codePoint != 10 && codePoint != 13) ||
                    codePoint in 0xD800..0xDFFF || codePoint in 0xFDD0..0xFDEF || (codePoint and 0xFFFF) >= 0xFFFE
                if (invalid) append('\uFFFD') else appendCodePoint(codePoint)
                index += Character.charCount(codePoint)
            }
        }
    }

    private data class Snapshot(val summary: PackageMaintenanceManifestReader.Summary, val size: Long, val digest: String)
    private data class Head(val path: String, val ids: Map<String, String>, val digest: String, val representations: Map<String, String>)
    private class Budget(val request: Request) { var bytes = 0L; var reads = 0 }
    private val types = setOf("user", "user_de", "data", "obb", "media")

    fun preview(request: Request): Plan {
        val id = UUID.randomUUID().toString()
        val budget = Budget(request)
        var scope = request.remote
        try {
            require(request.keepLatest == null || request.keepLatest > 0) { "最近N必须为正整数或留空" }
            require(request.maxSnapshots > 0 && request.maxManifestBytes > 0 && request.maxMetadataBytes > 0)
            scope = FileSnapshotChainUtil.packagesRoot(request.remote, request.packageName, request.userId)
            return graph(request, id, scope, budget)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            return Plan(id, request.triggerReason, scope, false, emptySet(), emptySet(), emptySet(), emptyList(),
                emptyList(), emptySet(), listOf("引用图中止：${e.message ?: e.javaClass.simpleName}"), budget.bytes,
                budget.reads, 0, 0, 0, "", emptyList())
        }
    }

    private fun graph(r: Request, planId: String, root: String, budget: Budget): Plan {
        val listings = linkedMapOf<String, List<SnapshotRemoteStore.RemoteEntry>?>()
        fun list(path: String, required: Boolean = false): List<SnapshotRemoteStore.RemoteEntry>? {
            checkActive()
            val entries = canonicalListing(store.listDirectory(path, true))
            if (required) requireNotNull(entries) { "目录缺失：$path" }
            listings[path] = entries
            return entries
        }
        val rootEntries = list(root, true).orEmpty()
        SnapshotHeadPublicationGuard.requireSettled(store, "$root/${FileSnapshotChainUtil.HEAD_FILE_NAME}")
        val snapshotDir = "$root/snapshots"
        val manifestEntries = list(snapshotDir, true).orEmpty()
        require(manifestEntries.size <= r.maxSnapshots) { "清单超过资源限制" }
        val snapshots = linkedMapOf<String, Snapshot>()
        for (entry in manifestEntries) {
            require(!entry.isDirectory && entry.name.endsWith(".json")) { "未知清单项：${entry.name}" }
            val sid = entry.name.removeSuffix(".json")
            val path = "$root/${FileSnapshotChainUtil.snapshotRelativePath(sid)}"
            val read = metadata(path, entry.size, r.maxManifestBytes, budget) { reader -> PackageMaintenanceManifestReader.read(reader) }
            val summary = read.first
            val m = summary.manifest
            require(m.snapshotId == sid && m.archivePrefix == r.packageName && m.dataType in types) { "清单包名/ID/类型不符：$path" }
            snapshots[sid] = Snapshot(summary, entry.size, read.second)
        }
        val heads = mutableListOf<Head>()
        val expected = r.registeredSnapshotIds.toMutableSet()
        val protected = r.protectedSnapshotIds.toMutableSet()
        val pendingObjects = mutableSetOf<String>()
        val knownObjects = linkedMapOf<String, FileSnapshotChainUtil.SnapshotObject>()
        fun define(obj: FileSnapshotChainUtil.SnapshotObject) {
            val previous = knownObjects.putIfAbsent(obj.objectId, obj)
            require(previous == null || previous == obj) { "对象定义冲突：${obj.objectId}" }
        }
        snapshots.values.forEach { snapshot ->
            define(snapshot.summary.manifest.base)
            snapshot.summary.manifest.deltaSteps.forEach { it.`object`?.let(::define) }
        }
        val logical = linkedMapOf<String, PackageLogicalSnapshot.Manifest>()
        val logicalDigests = linkedMapOf<String, String>()
        // Read journals before representations: an interrupted metadata PUT can leave a complete
        // JSON without its checksum/catalog. Only an exact recorded, inactive document may be
        // treated as an orphan. A document ever committed is always verified as retained history.
        val rootHasMaintenance = rootEntries.any { it.name == "maintenance" }
        val maintenanceListed = list("$root/maintenance", rootHasMaintenance)
        require(maintenanceListed == null || rootHasMaintenance) { "根目录列表漏报 maintenance 目录，列表可能截断" }
        val maintenanceEntries = maintenanceListed.orEmpty()
        if (maintenanceEntries.any { it.name == "gc-state.json" || it.name.startsWith("gc-") }) {
            return PackageGcCoordinator(store, checkActive).prepare(PackageGcCoordinator.Request(r), planId = planId).asPreview()
        }
        require(maintenanceEntries.all { !it.isDirectory && (it.name == "catalog.json" || it.name == PackageRemoteMaintenanceLock.LOCK_FILE_NAME || it.name.startsWith("rebase-") && it.name.endsWith(".json")) }) {
            "未知维护记录，不能完整计算引用图"
        }
        val journals = maintenanceEntries.filter { it.name != "catalog.json" && it.name != PackageRemoteMaintenanceLock.LOCK_FILE_NAME }.map { entry ->
            val read = metadata("$root/maintenance/${entry.name}", entry.size, r.maxManifestBytes, budget) { it.readText() }
            val journal = PackageRebaseCoordinator(store).parseJournal(read.first)
            require(journal.scope == root && entry.name == "rebase-${journal.planId}-${journal.state.lowercase()}.json") { "维护记录作用域/状态不符" }
            logicalDigests[entry.name] = read.second
            journal
        }
        val committedPlans = journals.filter { it.state == "COMMITTED" }.map { it.planId }.toSet()
        val rolledBackPlans = journals.filter { it.state == "ROLLED_BACK" }.map { it.planId }.toSet()
        val eligibleJournals = journals.filter { it.planId !in committedPlans }
        val actualRepresentations = mutableSetOf<String>()
        for (head in eligibleJournals.flatMap { it.heads }.distinctBy { it.path }) {
            val directory = head.path.substringBeforeLast('/')
            val entries = listings[directory] ?: list(directory, true).orEmpty()
            val entry = entries.singleOrNull { it.name == FileSnapshotChainUtil.HEAD_FILE_NAME && !it.isDirectory }
                ?: error("事务实际head缺失：${head.path}")
            val actual = metadata(head.path, entry.size, 4L * 1024 * 1024, budget) { it.readText() }.first
            val pendingChanges = eligibleJournals.filter { it.planId !in rolledBackPlans }.flatMap { it.heads }.filter { it.path == head.path }
            require(pendingChanges.all { actual == it.oldText || actual == it.newText }) { "事务head已被无关写入改变：${head.path}" }
            actualRepresentations += (FileSnapshotChainUtil.parseHead(actual) ?: error("事务实际head损坏")).representations.values
        }
        val orphanDocuments = linkedMapOf<String, PackageRebaseCoordinator.Observation>()
        for (document in eligibleJournals.flatMap { it.documents }.filter { it.path.startsWith("$root/representations/") && it.path.endsWith(".json") }) {
            val rep = document.path.substringAfterLast('/').removeSuffix(".json")
            if (rep in actualRepresentations) continue
            val previous = orphanDocuments.putIfAbsent(document.path, document)
            require(previous == null || previous == document) { "事务孤儿文档登记冲突：${document.path}" }
        }
        val orphanRepresentations = linkedSetOf<String>()
        val memberEntries = list("$root/members").orEmpty()
        require(memberEntries.all { !it.isDirectory && it.name.matches(Regex("[A-Za-z0-9._-]{1,128}-[a-f0-9]{64}[.]json")) }) { "未知成员目录项" }
        val memberCatalogs = linkedMapOf<String, Pair<PackageLogicalSnapshot.MemberCatalog, String>>()
        for (entry in memberEntries) {
            val path = "members/${entry.name}"
            val read = metadata("$root/$path", entry.size, r.maxManifestBytes, budget) { reader ->
                PackageLogicalSnapshot.readCatalog(reader) ?: error("损坏成员目录：$path")
            }
            memberCatalogs[path] = read
        }
        val representationEntries = list("$root/representations").orEmpty()
        require(representationEntries.all { !it.isDirectory && (it.name.endsWith(".json") || it.name.endsWith(".sha256")) }) { "未知表示目录项" }
        require(representationEntries.size <= r.maxSnapshots * 2) { "表示超过资源限制" }
        for (entry in representationEntries.filter { it.name.endsWith(".json") }) {
            val rep = entry.name.removeSuffix(".json")
            val path = "$root/representations/${entry.name}"
            orphanDocuments[path]?.let { registered ->
                val observed = metadata(path, entry.size, r.maxManifestBytes, budget) { it.readText() }
                require(entry.size == registered.size && observed.second == registered.sha256) { "事务孤儿文档大小/哈希不符：$path" }
                orphanRepresentations += rep
                logicalDigests[rep] = observed.second
            }
            if (rep in orphanRepresentations) continue
            val read = metadata(path, entry.size, r.maxManifestBytes, budget) { reader ->
                PackageLogicalSnapshot.readManifest(reader) ?: error("损坏逻辑表示：$path")
            }
            val manifest = read.first
            require(manifest.representationId == rep && manifest.archivePrefix == r.packageName && manifest.dataType in types) { "逻辑表示作用域不符：$path" }
            val checksum = representationEntries.singleOrNull { it.name == "$rep.sha256" } ?: error("表示校验缺失：$rep")
            val check = metadata("$root/representations/${checksum.name}", checksum.size, 1024, budget) { it.readText() }.first
            require(check == "${read.second}  $rep.json\n") { "表示SHA256不符：$rep" }
            PackageLogicalSnapshot.replayPlan(manifest) { ref ->
                val member = memberCatalogs[ref.path] ?: error("成员目录缺失：${ref.path}")
                val listed = memberEntries.single { "members/${it.name}" == ref.path }
                require(listed.size == ref.size && member.second == ref.sha256) { "成员目录大小/哈希不符：${ref.path}" }
                member.first
            }
            manifest.objects.forEach(::define)
            logical[rep] = manifest
            logicalDigests[rep] = read.second
        }
        require(snapshots.isNotEmpty() || logical.isNotEmpty()) { "清单为空" }
        val logicalById = logical.values.groupBy { it.snapshotId }
        val allIds = snapshots.keys + logicalById.keys
        fun head(path: String, size: Long, pin: Boolean = false) {
            SnapshotHeadPublicationGuard.requireSettled(store, path)
            val read = metadata(path, size, 4L * 1024 * 1024, budget, PackageMaintenanceManifestReader::json)
            require(read.first.keySet().all { it in setOf("schemaVersion", "snapshots", "representations") }) { "未知head字段/格式：$path" }
            val parsed = FileSnapshotChainUtil.parseHead(read.first.toString()) ?: error("损坏head：$path")
            require(parsed.snapshots.keys.all { it in types }) { "head含非packages类型：$path" }
            parsed.representations.forEach { (type, rep) ->
                val manifest = logical[rep] ?: error("head表示缺失：$rep")
                require(manifest.snapshotId == parsed.snapshots[type] && manifest.dataType == type) { "head表示身份不符：$path" }
            }
            heads += Head(path, parsed.snapshots, read.second, parsed.representations)
            expected.addAll(parsed.snapshots.values)
            if (pin) protected.addAll(parsed.snapshots.values)
        }
        val global = rootEntries.firstOrNull { it.name == FileSnapshotChainUtil.HEAD_FILE_NAME }
        require(global != null && !global.isDirectory) { "全局head缺失：$root" }
        head("$root/${global.name}", global.size)
        val catalogPath = "$root/maintenance/catalog.json"
        var catalogDigest: String? = null
        val catalogRetired = mutableSetOf<String>()
        val registeredVersions = r.registeredVersionDirs.toMutableSet()
        if (maintenanceEntries.isNotEmpty()) {
            val entries = maintenanceEntries
            for (journal in journals) {
                // This stage retains old roots even for a committed transaction; retirement is a later explicit operation.
                protected += journal.snapshotIds
                pendingObjects += journal.objectIds
            }
            entries.firstOrNull { it.name == "catalog.json" }?.let { entry ->
                val read = metadata(catalogPath, entry.size, 4L * 1024 * 1024, budget, PackageMaintenanceManifestReader::json)
                val catalog = read.first
                require(PackageMaintenanceManifestReader.integer(catalog, "schemaVersion") == 1L) { "未知维护catalog格式" }
                require(catalog.keySet().all { it in setOf("schemaVersion", "generation", "registeredSnapshotIds", "protectedSnapshotIds",
                    "pendingSnapshotIds", "retiredSnapshotIds", "registeredVersionDirs", "objects", "pendingObjectIds") }) { "未知catalog字段" }
                require((PackageMaintenanceManifestReader.optionalInteger(catalog, "generation") ?: 0L) >= 0)
                expected += strings(catalog, "registeredSnapshotIds")
                protected += strings(catalog, "protectedSnapshotIds")
                protected += strings(catalog, "pendingSnapshotIds")
                catalogRetired += strings(catalog, "retiredSnapshotIds")
                registeredVersions += strings(catalog, "registeredVersionDirs")
                pendingObjects += strings(catalog, "pendingObjectIds")
                catalog["objects"]?.let { objects ->
                    require(objects.isJsonArray)
                    objects.asJsonArray.forEach { value ->
                        // Reuse v1 object/part validation using a minimal manifest, without any object GET.
                        val objectDefinition = parseObject(value.asJsonObject)
                        // This is object-definition validation only; it is never written/restored
                        // as a v1 base. A standalone v2-only repository needs no old v1 entry tree.
                        val envelope = FileSnapshotChainUtil.SnapshotManifest(snapshotId = "catalog-object-validation", dataType = "user",
                            createdAt = 1, archivePrefix = r.packageName,
                            compressionType = when { objectDefinition.archiveName.endsWith(".tar.zst") -> "ZSTD";
                                objectDefinition.archiveName.endsWith(".tar.lz4") -> "LZ4"; else -> "TAR" }, base = objectDefinition)
                        require(FileSnapshotChainUtil.validateManifest(envelope).ok) { "损坏catalog对象" }
                        define(envelope.base)
                    }
                }
                catalogDigest = read.second
            }
        }
        val apps = join(r.remote, "apps")
        val versionDirs = mutableSetOf<String>()
        for (app in list(apps).orEmpty()) {
            if (!(app.name == r.packageName || app.name.endsWith("_${r.packageName}"))) continue
            require(app.isDirectory) { "应用版本根不是目录：${app.name}" }
            val appDir = "$apps/${app.name}"
            for (version in list(appDir, true).orEmpty()) {
                val name = version.name
                val user = "user_${r.userId}"
                if (!(name == user || name.startsWith("$user@"))) continue
                require(version.isDirectory && (name == user || name.matches(Regex("$user@[0-9]+")))) { "未知/异常同用户版本：$appDir/$name" }
                val dir = "$appDir/$name"
                versionDirs += dir
                val entries = list(dir, true).orEmpty()
                SnapshotHeadPublicationGuard.requireSettled(store, "$dir/${FileSnapshotChainUtil.HEAD_FILE_NAME}")
                val config = entries.firstOrNull { it.name == "package_restore_config.json" }
                if (config != null) {
                    require(!config.isDirectory)
                    val json = metadata("$dir/${config.name}", config.size, 4L * 1024 * 1024, budget, PackageMaintenanceManifestReader::json).first
                    val index = json.getAsJsonObject("indexInfo") ?: error("版本config缺indexInfo：$dir")
                    require(PackageMaintenanceManifestReader.string(index, "packageName") == r.packageName &&
                        PackageMaintenanceManifestReader.integer(index, "userId") == r.userId.toLong()) { "版本config作用域不符：$dir" }
                }
                val versionHead = entries.firstOrNull { it.name == FileSnapshotChainUtil.HEAD_FILE_NAME }
                require(entries.isEmpty() || versionHead != null) { "版本缺head，无法关联历史：$dir" }
                if (versionHead != null) {
                    require(!versionHead.isDirectory)
                    head("$dir/${versionHead.name}", versionHead.size, pin = '@' in name)
                }
            }
        }
        require(registeredVersions.all { it in versionDirs }) { "登记版本目录未出现在列表：${registeredVersions - versionDirs}" }
        expected += protected
        expected += catalogRetired
        require(expected.all { it in allIds }) { "登记/head/保护清单缺失：${expected - allIds}" }
        heads.forEach { h -> h.ids.forEach { (type, sid) ->
            require(if (type in h.representations) logical.getValue(h.representations.getValue(type)).dataType == type
                else snapshots[sid]?.summary?.manifest?.dataType == type) { "head类型不符：${h.path}" }
        } }
        fun closure(roots: Set<String>): Set<String> {
            val result = linkedSetOf<String>()
            for (start in roots) {
                var current: String? = start
                val seen = linkedSetOf<String>()
                while (current != null) {
                    require(seen.add(current)) { "父链循环：$current" }
                    if (current !in snapshots && current in logicalById) { result += current; break }
                    val snapshot = snapshots[current] ?: error("父清单缺失：$current")
                    result += current
                    val m = snapshot.summary.manifest
                    val parent = m.parentSnapshotId?.let { snapshots[it]?.summary?.manifest ?: error("父清单缺失：$it") }
                    if (parent != null) require(m.dataType == parent.dataType && m.compressionType == parent.compressionType &&
                        m.base == parent.base && m.deltaSteps.size == parent.deltaSteps.size + 1 && m.deltaSteps.dropLast(1) == parent.deltaSteps) { "父链定义不一致：$current" }
                    else require(m.deltaSteps.isEmpty()) { "无父清单却含增量：$current" }
                    current = m.parentSnapshotId
                }
                snapshots[start]?.summary?.manifest?.ancestorIds?.let { ancestors ->
                    require(ancestors == seen.toList().drop(1).reversed()) { "ancestorIds与父链不一致：$start" }
                }
            }
            return result
        }
        // Validate even an old, provisionally retired manifest; no bad record is skipped for GC.
        closure(snapshots.keys)
        fun dataType(sid: String) = snapshots[sid]?.summary?.manifest?.dataType ?: logicalById.getValue(sid).first().dataType
        fun createdAt(sid: String) = snapshots[sid]?.summary?.manifest?.createdAt ?: logicalById.getValue(sid).first().createdAt
        val activeSnapshots = allIds - catalogRetired
        val policyRoots = if (r.keepLatest == null) activeSnapshots else activeSnapshots.groupBy(::dataType).values.flatMap { group ->
            group.sortedWith(compareByDescending<String> { createdAt(it) }.thenBy { it }).take(r.keepLatest)
        }.toSet()
        val proposed = (allIds - policyRoots) + catalogRetired
        val roots = (policyRoots - catalogRetired) + protected + heads.flatMap { it.ids.values }
        val retained = closure(roots.toSet())
        val retirement = proposed - retained
        val blockedRetirement = proposed.intersect(retained)
        val references = knownObjects.keys.associateWith { linkedSetOf<String>() }.toMutableMap()
        retained.forEach { sid ->
            snapshots[sid]?.let { FileSnapshotChainUtil.chainObjectIds(it.summary.manifest).forEach { oid -> references.getValue(oid).add(sid) } }
            logicalById[sid].orEmpty().forEach { m -> m.objects.forEach { references.getValue(it.objectId).add("$sid/${m.representationId}") } }
        }
        pendingObjects.forEach { oid -> require(oid in knownObjects) { "未完成事务对象定义缺失：$oid" }; references.getValue(oid).add("未完成事务") }
        val objectEntries = list("$root/objects", true).orEmpty()
        require(objectEntries.all { it.isDirectory }) { "objects根含未知文件" }
        val available = objectEntries.map { it.name }.toSet()
        require(knownObjects.keys.all { it in available }) { "已知对象缺失：${knownObjects.keys - available}" }
        val decisions = mutableListOf<ObjectDecision>()
        for (entry in objectEntries) {
            val dir = "$root/objects/${entry.name}"
            val files = list(dir, true).orEmpty()
            val obj = knownObjects[entry.name] ?: continue
            val expectedNames = obj.parts.map { it.name }.toSet() + "${obj.archiveName}.md5"
            require(files.map { it.name }.toSet() == expectedNames && files.none { it.isDirectory }) { "对象分卷/校验集合不符：${obj.objectId}" }
            val actual = files.associateBy { it.name }
            obj.parts.forEach { require(actual.getValue(it.name).size == it.size) { "分卷大小不符：${obj.objectId}/${it.name}" } }
            require(actual.getValue("${obj.archiveName}.md5").size > 0) { "校验文件为空：${obj.objectId}" }
            val refs = references.getValue(obj.objectId).toSet()
            val fileDecisions = files.map { FileDecision("$dir/${it.name}", it.size, if (it.name.endsWith(".md5")) "校验（列表大小）" else "分卷") }
            decisions += ObjectDecision(obj.objectId, fileDecisions, fileDecisions.fold(0L) { s, f -> Math.addExact(s, f.size) }, refs,
                if (refs.isEmpty()) "所有保留根均无引用；归属由清单/catalog证明；退役需另行确认" else "仍被保留根引用")
        }
        // Second full enumeration occurs after all graph reads, not twice back-to-back on one cache.
        for ((path, previous) in listings) {
            checkActive()
            require(canonicalListing(store.listDirectory(path, true)) == previous) { "两次Refresh列表不一致：$path" }
        }
        heads.forEach { h ->
            SnapshotHeadPublicationGuard.requireSettled(store, h.path)
            val size = listings[h.path.substringBeforeLast('/')]?.firstOrNull { it.name == h.path.substringAfterLast('/') }?.size ?: error("head未登记在目录")
            require(metadata(h.path, size, 4L * 1024 * 1024, budget, PackageMaintenanceManifestReader::json).second == h.digest) { "预览中head变化：${h.path}" }
        }
        catalogDigest?.let { digest ->
            val size = listings["$root/maintenance"]!!.single { it.name == "catalog.json" }.size
            require(metadata(catalogPath, size, 4L * 1024 * 1024, budget, PackageMaintenanceManifestReader::json).second == digest) { "预览中catalog变化" }
        }
        val estimates = heads.flatMap { h -> h.ids.filterKeys { it !in h.representations }.values }.distinct().map { sid ->
            val snapshot = snapshots.getValue(sid)
            val chain = closure(setOf(sid))
            val members = chain.fold(0L) { sum, cid -> Math.addExact(sum, snapshots.getValue(cid).summary.memberMetadataBytes) }
            RebaseEstimate(sid, snapshot.summary.manifest.dataType, "flat-${planId.take(8)}-$sid".take(128),
                FileSnapshotChainUtil.chainObjectIds(snapshot.summary.manifest).toSet(), Math.addExact(snapshot.size, Math.addExact(snapshot.summary.fileCount * 24, members)))
        }
        val restrictions = buildList {
            add("此引用图仅预览；GC和真实目录执行锁定")
            if (r.capability == Capability.UNKNOWN) add("未知后端能力；未证明有效刷新/可见性，不能执行")
            if (r.keepLatest == null) add("最近N未配置，不生成历史退役提议")
            if (blockedRetirement.isNotEmpty()) add("v1父链或版本head仍引用拟退役快照，需验证逻辑合并/显式版本退役后才能回收")
            if ((available - knownObjects.keys).isNotEmpty()) add("未知归属对象保守保留，不凭名称或时间判定可删")
            add("校验文件只核对列表存在/非空及观察大小，不GET对象或校验内容，不冒称内容哈希已验证")
        }
        val digest = hash((root + snapshots.entries.sortedBy { it.key }.joinToString { "${it.key}:${it.value.digest}" } + heads.joinToString { it.digest } +
            catalogDigest.orEmpty() + logicalDigests.toSortedMap().toString() + memberCatalogs.mapValues { it.value.second }.toSortedMap().toString() +
            retained.sorted().joinToString() + r.keepLatest + listings.entries.joinToString { "${it.key}:${it.value}" }).toByteArray())
        return Plan(planId, r.triggerReason, root, true, retained, retirement, blockedRetirement, decisions.filter { it.referencedBy.isNotEmpty() },
            decisions.filter { it.referencedBy.isEmpty() }, available - knownObjects.keys, restrictions, budget.bytes, budget.reads,
            listings.size, heads.size, protected.size, digest, estimates, orphanRepresentations = orphanRepresentations)
    }

    private fun canonicalListing(entries: List<SnapshotRemoteStore.RemoteEntry>?): List<SnapshotRemoteStore.RemoteEntry>? = entries?.map {
        require('/' !in it.name && FileSnapshotChainUtil.isSafeRelativePath(it.name)) { "非法目录项：${it.name}" }
        require(it.isDirectory || it.size >= 0) { "文件大小缺失：${it.name}" }
        it.copy(size = if (it.isDirectory) -1 else it.size)
    }?.sortedBy { it.name }?.also { require(it.map { e -> e.name }.toSet().size == it.size) { "重复目录项" } }

    private fun <T> metadata(path: String, expectedSize: Long, limit: Long, budget: Budget, parse: (java.io.Reader) -> T): Pair<T, String> {
        require(expectedSize >= 0 && expectedSize <= limit) { "元数据超过资源限制：$path" }
        // Paths are constructed solely for manifests/heads/catalog/version config. The network adapter independently fences GETs.
        val input = store.openMetadata(path) ?: error("元数据缺失：$path")
        budget.reads++
        val digest = MessageDigest.getInstance("SHA-256")
        var count = 0L
        val counted = object : InputStream() {
            override fun read(): Int { val byte = input.read(); if (byte >= 0) record(byteArrayOf(byte.toByte()), 0, 1); return byte }
            override fun read(b: ByteArray, off: Int, len: Int): Int { val n = input.read(b, off, len); if (n > 0) record(b, off, n); return n }
            private fun record(b: ByteArray, off: Int, n: Int) {
                checkActive(); count += n; budget.bytes = Math.addExact(budget.bytes, n.toLong())
                require(count <= expectedSize && count <= limit && budget.bytes <= budget.request.maxMetadataBytes) { "元数据大小/总资源限制异常：$path" }
                digest.update(b, off, n)
            }
            override fun close() = input.close()
        }
        val decoder = Charsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT).onUnmappableCharacter(CodingErrorAction.REPORT)
        val result = InputStreamReader(counted, decoder).use(parse)
        require(count == expectedSize) { "元数据截断/列表大小不符：$path $count/$expectedSize" }
        return result to digest.digest().joinToString("") { "%02x".format(it) }
    }
    private fun strings(json: JsonObject, key: String): Set<String> {
        val value = json[key] ?: return emptySet()
        require(value.isJsonArray) { "无效catalog数组：$key" }
        val values = value.asJsonArray.map { require(it.isJsonPrimitive && it.asJsonPrimitive.isString); it.asString }
        require(values.size == values.toSet().size) { "重复catalog项：$key" }
        return values.toSet()
    }
    private fun parseObject(json: JsonObject): FileSnapshotChainUtil.SnapshotObject {
        val read = PackageMaintenanceManifestReader
        read.validateObjectFields(json)
        return FileSnapshotChainUtil.SnapshotObject(read.string(json, "objectId"), read.string(json, "archiveName"), read.string(json, "md5"),
            read.integer(json, "totalSize"), json.getAsJsonArray("parts").map {
                FileSnapshotChainUtil.ObjectPart(read.string(it.asJsonObject, "name"), read.integer(it.asJsonObject, "size"))
            })
    }
    private fun join(root: String, tail: String) = "${root.trimEnd('/')}/$tail"
    private fun hash(bytes: ByteArray) = MessageDigest.getInstance("SHA-256").digest(bytes).joinToString("") { "%02x".format(it) }
}
