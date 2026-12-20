package com.xayah.core.util

import com.google.gson.GsonBuilder
import com.google.gson.JsonObject
import kotlinx.coroutines.CancellationException
import java.security.MessageDigest
import java.util.UUID

/** Only the marked packages fixture can implement this capability. No archive GET, MOVE or COPY. */
interface PackageGcStore : PackageMaintenanceReadStore {
    fun requireIsolation()
    fun writeNewMaintenance(path: String, text: String)
    fun replaceState(path: String, expectedText: String?, text: String)
    /** Called only after a durable, expired per-file purge intent; 404 reconciliation is idempotent. */
    fun deleteFile(path: String, expectedSize: Long)
    /** Optional remote mutual exclusion lock for GC execution (H17). */
    fun acquireRemoteLock(scope: String, reason: String): AutoCloseable = AutoCloseable {}
}

/** Manual original-location quarantine. Every deletion needs an older mark and a fresh full graph. */
class PackageGcCoordinator(
    private val store: PackageMaintenanceReadStore,
    private val checkActive: () -> Unit = {},
    private val clock: () -> Long = { System.currentTimeMillis() },
    private val checkpoint: (String) -> Unit = {},
) {
    enum class Action { QUARANTINE, SWEEP }
    data class Request(
        val preview: PackageMaintenancePreview.Request,
        val graceMillis: Long = 7L * 24 * 60 * 60 * 1000,
        val protectedVersionDirs: Set<String> = emptySet(),
    )
    data class FileRecord(val path: String, val size: Long, val kind: String)
    data class ObjectRecord(
        val objectId: String, val files: List<FileRecord>, val size: Long,
        val markedAt: Long, val purgeAfter: Long, val planId: String,
        val status: String = "QUARANTINED", val deletedFiles: Set<String> = emptySet(),
        val deletingPath: String? = null,
    )
    data class State(
        val schemaVersion: Int = 1, val kind: String = "packages-gc-state", val scope: String,
        val generation: Long = 0, val retiredSnapshotIds: Set<String> = emptySet(),
        val retiredVersionDirs: Set<String> = emptySet(), val protectedSnapshotIds: Set<String> = emptySet(),
        val protectedVersionDirs: Set<String> = emptySet(), val objects: List<ObjectRecord> = emptyList(),
        val completedPlanIds: Set<String> = emptySet(),
    )
    data class Journal(
        val schemaVersion: Int = 1, val kind: String = "packages-gc-plan", val planId: String,
        val action: String, val scope: String, val graphDigest: String, val createdAt: Long,
        val graceMillis: Long, val retirementSnapshotIds: Set<String>, val retirementVersionDirs: Set<String>,
        val quarantine: List<ObjectRecord>, val purge: List<ObjectRecord>, val cancelledObjectIds: Set<String>,
        val protectedSnapshotIds: Set<String> = emptySet(), val protectedVersionDirs: Set<String> = emptySet(),
    )
    data class ExecutionMetadataEstimate(
        val downloadBytes: Long, val uploadBytes: Long, val graphRevalidations: Long,
        val stateWrites: Long, val journalBytes: Long, val maxStateBytes: Long,
    )
    data class Plan(
        val planId: String, val action: Action, val request: Request, val scope: String, val createdAt: Long,
        val complete: Boolean, val executionAllowed: Boolean, val graphDigest: String,
        val retainedSnapshotIds: Set<String>, val retirementSnapshotIds: Set<String>,
        val retirementVersionDirs: Set<String>, val blockedRetirementSnapshotIds: Set<String>,
        val quarantine: List<ObjectRecord>, val purge: List<ObjectRecord>, val cancelledObjectIds: Set<String>,
        val retainedObjects: List<PackageMaintenancePreview.ObjectDecision>, val unknownObjects: Set<String>,
        val metadataDownloadBytes: Long, val metadataReads: Int, val directoriesCompared: Int,
        val headCount: Int, val protectedSnapshotCount: Int, val blockedReasons: List<String>,
        val state: State, val stateText: String?,
    ) {
        val estimatedReleaseBytes: Long get() = (if (action == Action.SWEEP) purge else quarantine).fold(0L) { s, o -> Math.addExact(s, o.size) }
        val referenceSnapshotCount: Int get() = retainedSnapshotIds.size
        /** Local sizing only: no store access, content reads or speculative archive reconstruction. */
        val executionMetadataEstimate: ExecutionMetadataEstimate? get() {
            if (!complete) return null
            val journal = Journal(planId = planId, action = action.name, scope = scope, graphDigest = graphDigest,
                createdAt = createdAt, graceMillis = request.graceMillis, retirementSnapshotIds = retirementSnapshotIds,
                retirementVersionDirs = retirementVersionDirs, quarantine = quarantine, purge = purge,
                cancelledObjectIds = cancelledObjectIds, protectedSnapshotIds = request.preview.protectedSnapshotIds,
                protectedVersionDirs = request.protectedVersionDirs)
            val journalBytes = serializeJournal(journal).toByteArray(Charsets.UTF_8).size.toLong()
            val records = state.objects.associateBy { it.objectId }.toMutableMap()
            if (action == Action.QUARANTINE) quarantine.forEach { records.putIfAbsent(it.objectId, it) }
            // Keep cancelled records in this size bound and allow the longest decimal timestamps/generation.
            val wrapper = state.copy(generation = Long.MAX_VALUE, objects = emptyList(),
                retiredSnapshotIds = state.retiredSnapshotIds + retirementSnapshotIds,
                retiredVersionDirs = state.retiredVersionDirs + retirementVersionDirs,
                protectedSnapshotIds = state.protectedSnapshotIds + request.preview.protectedSnapshotIds,
                protectedVersionDirs = state.protectedVersionDirs + request.protectedVersionDirs,
                completedPlanIds = state.completedPlanIds + planId)
            var maxStateBytes = serializeState(wrapper).toByteArray(Charsets.UTF_8).size.toLong()
            for (record in records.values) {
                val sized = record.copy(markedAt = Long.MAX_VALUE - 1, purgeAfter = Long.MAX_VALUE)
                val paths = record.files.map { it.path }.toSet()
                val pending = paths.maxBy { gson.toJson(it).toByteArray(Charsets.UTF_8).size }
                // Bound both the final deletedFiles list and the transient durable deletingPath intent.
                val variants = listOf(sized, sized.copy(status = "DELETED", deletedFiles = paths, deletingPath = null),
                    sized.copy(status = "PURGING", deletedFiles = paths - pending, deletingPath = pending))
                maxStateBytes = estimateAdd(maxStateBytes, variants.maxOf { gson.toJson(it).toByteArray(Charsets.UTF_8).size.toLong() })
            }
            maxStateBytes = estimateAdd(maxStateBytes, (records.size - 1).coerceAtLeast(0).toLong())
            val remainingFiles = purge.fold(0L) { total, record -> estimateAdd(total, record.files.count { it.path !in record.deletedFiles }.toLong()) }
            val graphRevalidations = if (action == Action.QUARANTINE) 1L else estimateAdd(estimateAdd(1L, purge.size.toLong()), remainingFiles)
            val stateWrites = if (action == Action.QUARANTINE) 1L else
                estimateAdd(estimateAdd(1L, if (cancelledObjectIds.isEmpty()) 0L else 1L), estimateMultiply(2L, remainingFiles))
            // A strict graph reads each metadata body twice. Replace the observed state with its upper size,
            // and allow this plan to exist already on retry. The writer also GETs CAS state and reads it back.
            val oldStateBytes = stateText?.toByteArray(Charsets.UTF_8)?.size?.toLong() ?: 0L
            val graphWithoutState = (metadataDownloadBytes - estimateMultiply(2L, oldStateBytes)).coerceAtLeast(0L)
            val perGraph = estimateAdd(graphWithoutState, estimateMultiply(2L, estimateAdd(journalBytes, maxStateBytes)))
            val download = estimateAdd(estimateMultiply(perGraph, graphRevalidations),
                estimateAdd(estimateMultiply(2L, journalBytes), estimateMultiply(estimateMultiply(2L, maxStateBytes), stateWrites)))
            val upload = estimateAdd(journalBytes, estimateMultiply(maxStateBytes, stateWrites))
            return ExecutionMetadataEstimate(download, upload, graphRevalidations, stateWrites, journalBytes, maxStateBytes)
        }
        fun renderText(): String = buildString {
            appendLine("实验 GC dry-run：默认关闭；仅手动；真实目录执行锁定")
            appendLine("触发原因：${request.preview.triggerReason}；计划 ID：$planId；动作：$action")
            appendLine("作用域：$scope；引用图：${if (complete) "完整对账" else "不完整，整批中止"}；摘要：$graphDigest")
            appendLine("引用快照 $referenceSnapshotCount；head $headCount；保护快照 $protectedSnapshotCount；双 Refresh 目录 $directoriesCompared")
            appendLine("保留对象 ${retainedObjects.size}；原地隔离 ${quarantine.size}；过期候选 ${purge.size}；取消隔离 ${cancelledObjectIds.size}；未知归属保留 ${unknownObjects.size}")
            appendLine("拟退役快照 ${retirementSnapshotIds.size}；历史版本 ${retirementVersionDirs.size}；父链/保护阻挡 ${blockedRetirementSnapshotIds.size}")
            appendLine("宽限期 ${request.graceMillis} ms；标记以实际执行时间起算；预计释放 $estimatedReleaseBytes B（列表/清单估算，非立即释放）")
            appendLine("元数据 GET $metadataReads 次 / $metadataDownloadBytes B；对象内容下载/上传 0 B；MOVE/COPY/DELETE 0；未写任何云端对象")
            executionMetadataEstimate?.let { estimate ->
                appendLine("执行预计元数据正文下载 ${estimate.downloadBytes} B / 上传 ${estimate.uploadBytes} B（保守估算，单次无重试）；对象内容下载/上传 0 B")
                appendLine("估算依据：完整图复核 ${estimate.graphRevalidations} 次；状态 CAS ${estimate.stateWrites} 次；计划 ${estimate.journalBytes} B；状态上界 ${estimate.maxStateBytes} B")
                appendLine("元数据成本随保留的全量清单/维护记录和候选分卷数增长；执行复核与可变状态实际大小可能不同；未计 HTTP 头、列表 XML、能力标记和失败重试")
            } ?: appendLine("执行元数据流量无法估算：引用图不完整，必须中止")
            appendLine("${if (executionAllowed) "仅已核验隔离后端可二次确认执行" else "未知/真实后端只预览，执行关闭"}；旧计划遇新引用必须拒绝，重新预览后取消标记")
            retirementSnapshotIds.sorted().forEach { appendLine("拟退役清单：$it（仅逻辑退役，保留解析/归属证据）") }
            retirementVersionDirs.sorted().forEach { appendLine("拟退役历史版本：$it（不删版本目录）") }
            retainedObjects.forEach { appendLine("保留 ${it.objectId} / ${it.size} B：${it.referencedBy.sorted().joinToString()}") }
            (if (action == Action.SWEEP) purge else quarantine).forEach { o ->
                appendLine("${if (action == Action.SWEEP) "过期候选" else "原地隔离候选"} ${o.objectId} / ${o.size} B；完整保留图无引用；期限 ${o.purgeAfter}")
                o.files.forEach { appendLine("  ${it.path} / ${it.size} B / ${it.kind}") }
            }
            cancelledObjectIds.sorted().forEach { appendLine("取消标记：$it，现有保留根重新引用") }
            blockedReasons.forEach { appendLine("阻断/限制：$it") }
        }.let { PackageMaintenancePreview.safeReportText(it) }
        fun asPreview() = PackageMaintenancePreview.Plan(planId, request.preview.triggerReason, scope, complete,
            retainedSnapshotIds, retirementSnapshotIds, blockedRetirementSnapshotIds, retainedObjects,
            quarantine.map { o -> PackageMaintenancePreview.ObjectDecision(o.objectId, o.files.map { PackageMaintenancePreview.FileDecision(it.path, it.size, it.kind) }, o.size, emptySet(), "完整图无引用；原地隔离后宽限期复核") },
            unknownObjects, blockedReasons, metadataDownloadBytes, metadataReads, directoriesCompared, headCount,
            protectedSnapshotCount, graphDigest, emptyList(), executionAllowed = false)
    }
    data class Result(
        val planId: String, val status: String, val quarantinedObjects: Int, val deletedObjects: Int,
        val deletedFiles: Int, val cancelledObjects: Int, val retiredSnapshots: Int, val retiredVersions: Int,
        val metadataUploadedBytes: Long, val metadataDownloadedBytes: Long, val failures: List<String>,
    ) {
        fun renderText() = buildString {
            appendLine("实验 GC；计划 ID：$planId；状态：$status；真实目录执行仍锁定")
            appendLine("原地隔离 $quarantinedObjects；永久删除对象 $deletedObjects / 文件 $deletedFiles；取消隔离 $cancelledObjects；退役快照 $retiredSnapshots / 历史版本 $retiredVersions")
            appendLine("元数据上传 $metadataUploadedBytes B / 下载 $metadataDownloadedBytes B；对象内容下载/上传 0 B；MOVE/COPY 0")
            appendLine("永久删除仅限既有标记过期后逐项复核；未提交对象标记/清单不影响恢复；部分成功以逐文件意图记录重试")
            failures.forEach { appendLine("失败对象/原因：$it") }
        }.let { PackageMaintenancePreview.safeReportText(it) }
    }

    fun prepare(request: Request, action: Action = Action.QUARANTINE, planId: String = UUID.randomUUID().toString()): Plan {
        val now = clock()
        val scope = runCatching { FileSnapshotChainUtil.packagesRoot(request.preview.remote, request.preview.packageName, request.preview.userId) }.getOrDefault(request.preview.remote)
        try {
            require(ID.matches(planId) && now >= 0 && request.graceMillis > 0) { "非法计划 ID / 宽限期" }
            Math.addExact(now, request.graceMillis)
            val graph = PackageGcGraph(store, checkActive).read(request, action)
            val old = graph.state.objects.associateBy { it.objectId }
            val cancelled = old.values.filter { it.objectId in graph.referencedObjectIds }.map { it.objectId }.toSet()
            val candidates = graph.candidates.map { obj ->
                old[obj.objectId]?.also { require(it.files == obj.files && it.size == obj.size) { "隔离对象布局已变化：${obj.objectId}" } }
                    ?: ObjectRecord(obj.objectId, obj.files, obj.size, now, Math.addExact(now, request.graceMillis), planId)
            }
            val purge = if (action == Action.SWEEP) candidates.filter { it.status != "DELETED" && now >= it.purgeAfter } else emptyList()
            return Plan(planId, action, request, scope, now, true, request.preview.capability == PackageMaintenancePreview.Capability.VERIFIED,
                graph.digest, graph.retainedSnapshotIds, graph.retirementSnapshotIds, graph.retirementVersionDirs, graph.blockedRetirementIds,
                candidates.filter { it.status != "DELETED" }, purge, cancelled, graph.retainedObjects, graph.unknownObjects,
                graph.downloadedBytes, graph.reads, graph.directoriesCompared, graph.headCount, graph.protectedSnapshotCount,
                buildList { if (request.preview.capability != PackageMaintenancePreview.Capability.VERIFIED) add("未知/真实后端仅预览"); if (request.preview.keepLatest == null) add("最近N未配置，保守保留未退役历史"); add("隔离原地标记，不复制归档；清单/成员目录保留为归属证据") }, graph.state, graph.stateText)
        } catch (e: CancellationException) { throw e }
        catch (e: Exception) {
            return Plan(planId, action, request, scope, now, false, false, "", emptySet(), emptySet(), emptySet(), emptySet(),
                emptyList(), emptyList(), emptySet(), emptyList(), emptySet(), 0, 0, 0, 0, 0,
                listOf("引用图中止，零删除：${e.message ?: e.javaClass.simpleName}"), State(scope = scope), null)
        }
    }

    fun execute(plan: Plan, writer: PackageGcStore): Result {
        var uploaded = 0L
        var downloaded = 0L
        var marked = 0
        var removedObjects = 0
        var removedFiles = 0
        var cancelled = 0
        var state = plan.state
        var stateText = plan.stateText
        var failedPath = plan.scope
        fun result(status: String, reasons: List<String> = emptyList()) = Result(plan.planId, status, marked, removedObjects,
            removedFiles, cancelled, state.retiredSnapshotIds.size, state.retiredVersionDirs.size, uploaded, downloaded, reasons)
        var remoteLock: AutoCloseable? = null
        try {
            writer.requireIsolation()
            require(plan.complete && plan.executionAllowed) { "计划未通过完整图/隔离能力，零删除" }
            require(plan.scope == FileSnapshotChainUtil.packagesRoot(plan.request.preview.remote, plan.request.preview.packageName, plan.request.preview.userId))
            remoteLock = writer.acquireRemoteLock(plan.scope, "gc:${plan.action}:${plan.planId}")
            val journal = Journal(planId = plan.planId, action = plan.action.name, scope = plan.scope, graphDigest = plan.graphDigest,
                createdAt = plan.createdAt, graceMillis = plan.request.graceMillis, retirementSnapshotIds = plan.retirementSnapshotIds,
                retirementVersionDirs = plan.retirementVersionDirs, quarantine = plan.quarantine, purge = plan.purge, cancelledObjectIds = plan.cancelledObjectIds,
                protectedSnapshotIds = plan.request.preview.protectedSnapshotIds, protectedVersionDirs = plan.request.protectedVersionDirs)
            val journalText = serializeJournal(journal)
            val journalPath = "${plan.scope}/maintenance/gc-${plan.planId}.json"
            val existing = readText(journalPath)
            downloaded += existing?.toByteArray(Charsets.UTF_8)?.size ?: 0
            require(existing == null || existing == journalText) { "计划 ID 与不可变记录冲突，零删除" }
            val fresh = PackageGcGraph(store, checkActive).read(plan.request, plan.action)
            downloaded = Math.addExact(downloaded, fresh.downloadedBytes)
            require(fresh.digest == plan.graphDigest) { "引用图/head/清单已变化，旧 GC 计划中止，零删除；请重新预览" }
            state = fresh.state
            stateText = fresh.stateText
            if (plan.planId in state.completedPlanIds) return result("ALREADY_COMMITTED")
            checkpoint("before-plan")
            if (existing == null) { writer.writeNewMaintenance(journalPath, journalText); uploaded += journalText.toByteArray(Charsets.UTF_8).size }
            checkpoint("after-plan")
            fun publish(next: State) {
                require(next.generation == Math.addExact(state.generation, 1))
                val text = serializeState(next)
                writer.replaceState("${plan.scope}/maintenance/gc-state.json", stateText, text)
                uploaded = Math.addExact(uploaded, text.toByteArray(Charsets.UTF_8).size.toLong())
                state = next; stateText = text
            }
            if (plan.action == Action.QUARANTINE) {
                val now = clock(); require(now >= plan.createdAt)
                val old = state.objects.associateBy { it.objectId }
                val records = old.toMutableMap()
                plan.cancelledObjectIds.forEach { id -> require(id in fresh.referencedObjectIds); records.remove(id); cancelled++ }
                val freshCandidates = fresh.candidates.associateBy { it.objectId }
                for (record in plan.quarantine) {
                    require(record.objectId !in fresh.referencedObjectIds)
                    val freshCandidate = freshCandidates[record.objectId]
                    require(freshCandidate != null && freshCandidate.files == record.files && freshCandidate.size == record.size) {
                        "隔离候选与最新完整图不符：${record.objectId}"
                    }
                    if (record.objectId !in records) {
                        records[record.objectId] = record.copy(markedAt = now, purgeAfter = Math.addExact(now, plan.request.graceMillis), planId = plan.planId)
                        marked++
                    }
                }
                publish(state.copy(generation = Math.addExact(state.generation, 1), retiredSnapshotIds = plan.retirementSnapshotIds,
                    retiredVersionDirs = plan.retirementVersionDirs, protectedSnapshotIds = state.protectedSnapshotIds + plan.request.preview.protectedSnapshotIds,
                    protectedVersionDirs = state.protectedVersionDirs + plan.request.protectedVersionDirs, objects = records.values.sortedBy { it.objectId },
                    completedPlanIds = state.completedPlanIds + plan.planId))
                checkpoint("after-quarantine")
                return result("COMMITTED")
            }
            // All targets are reconciled against the fresh full graph BEFORE the first irreversible operation.
            val freshCandidates = fresh.candidates.associateBy { it.objectId }
            for (target in plan.purge) {
                val current = state.objects.singleOrNull { it.objectId == target.objectId } ?: error("隔离标记消失：${target.objectId}")
                require(current.objectId !in fresh.referencedObjectIds && clock() >= current.purgeAfter)
                require(current.markedAt == target.markedAt && current.purgeAfter == target.purgeAfter && current.files == target.files && current.planId == target.planId)
                require(freshCandidates[target.objectId]?.files == target.files) { "计划对象布局变化：${target.objectId}" }
            }
            if (plan.cancelledObjectIds.isNotEmpty()) {
                plan.cancelledObjectIds.forEach { require(it in fresh.referencedObjectIds) }
                publish(state.copy(generation = Math.addExact(state.generation, 1), objects = state.objects.filterNot { it.objectId in plan.cancelledObjectIds }))
                cancelled = plan.cancelledObjectIds.size
            }
            for (target in plan.purge) {
                failedPath = target.objectId
                checkActive()
                val graph = PackageGcGraph(store, checkActive).read(plan.request, Action.SWEEP)
                downloaded = Math.addExact(downloaded, graph.downloadedBytes)
                require(graph.digest == plan.graphDigest && target.objectId !in graph.referencedObjectIds) { "逐对象完整图复核失败：${target.objectId}" }
                require(graph.stateText == stateText) { "维护状态被其他写入改变：${target.objectId}" }
                var record = state.objects.single { it.objectId == target.objectId }
                if (record.status == "DELETED") continue
                require(clock() >= record.purgeAfter && record.files == target.files)
                for (file in record.files) {
                    if (file.path in record.deletedFiles) continue
                    failedPath = file.path
                    checkActive()
                    record = record.copy(status = "PURGING", deletingPath = file.path)
                    publish(state.copy(generation = Math.addExact(state.generation, 1), objects = state.objects.map { if (it.objectId == record.objectId) record else it }))
                    checkpoint("before-delete:${file.path}")
                    writer.deleteFile(file.path, file.size)
                    removedFiles++
                    checkpoint("after-delete:${file.path}")
                    record = record.copy(deletedFiles = record.deletedFiles + file.path, deletingPath = null)
                    if (record.deletedFiles.size == record.files.size) record = record.copy(status = "DELETED")
                    publish(state.copy(generation = Math.addExact(state.generation, 1), objects = state.objects.map { if (it.objectId == record.objectId) record else it }))
                }
                if (record.status == "DELETED") removedObjects++
            }
            publish(compactState(state.copy(generation = Math.addExact(state.generation, 1), completedPlanIds = state.completedPlanIds + plan.planId), fresh.referencedObjectIds + fresh.candidates.map { it.objectId }))
            return result("COMMITTED")
        } catch (e: CancellationException) { throw e }
        catch (e: Exception) { return result(if (removedFiles > 0) "PARTIAL" else "ABORTED", listOf("$failedPath：${e.message ?: e.javaClass.simpleName}")) }
        finally { runCatching { remoteLock?.close() } }
    }

    private fun readText(path: String): String? = store.openMetadata(path)?.use { input ->
        val out = java.io.ByteArrayOutputStream(); val buffer = ByteArray(8192)
        while (true) { checkActive(); val n = input.read(buffer); if (n < 0) break; require(out.size().toLong() + n <= MAX_GC_STATE_BYTES); out.write(buffer, 0, n) }
        Charsets.UTF_8.newDecoder().onMalformedInput(java.nio.charset.CodingErrorAction.REPORT).onUnmappableCharacter(java.nio.charset.CodingErrorAction.REPORT)
            .decode(java.nio.ByteBuffer.wrap(out.toByteArray())).toString()
    }

    companion object {
        /** Unified maximum size for GC state and plan metadata across Graph, Coordinator, RestoreGuard, and Store (H19). */
        const val MAX_GC_STATE_BYTES: Long = 16L * 1024L * 1024L
        private val ID = Regex("(?!\\.{1,2}$)[A-Za-z0-9._-]{1,128}")
        private val gson = GsonBuilder().disableHtmlEscaping().serializeNulls().create()
        private fun estimateAdd(a: Long, b: Long): Long = if (b > Long.MAX_VALUE - a) Long.MAX_VALUE else a + b
        private fun estimateMultiply(a: Long, b: Long): Long = if (a != 0L && b > Long.MAX_VALUE / a) Long.MAX_VALUE else a * b
        internal fun hash(value: String): String = MessageDigest.getInstance("SHA-256").digest(value.toByteArray(Charsets.UTF_8)).joinToString("") { "%02x".format(it) }
        fun compactState(state: State, activeKnownObjectIds: Set<String>): State {
            val keptObjects = state.objects.filter { it.status != "DELETED" || it.objectId in activeKnownObjectIds }
            return if (keptObjects.size == state.objects.size) state else state.copy(objects = keptObjects)
        }
        fun serializeState(value: State): String {
            validateState(value)
            val text = gson.toJson(value) + "\n"
            require(text.toByteArray(Charsets.UTF_8).size.toLong() <= MAX_GC_STATE_BYTES) {
                "GC 状态大小超过统一上限（$MAX_GC_STATE_BYTES B）"
            }
            return text
        }
        fun serializeJournal(value: Journal): String { validateJournal(value); return gson.toJson(value) + "\n" }
        fun parseState(text: String): State {
            val json = PackageMaintenanceManifestReader.json(text.reader())
            require(json.keySet() == setOf("schemaVersion", "kind", "scope", "generation", "retiredSnapshotIds", "retiredVersionDirs", "protectedSnapshotIds", "protectedVersionDirs", "objects", "completedPlanIds")) { "GC 状态未知/缺字段" }
            val r = PackageMaintenanceManifestReader
            require(r.integer(json, "schemaVersion") == 1L)
            val state = State(1, r.string(json, "kind"), r.string(json, "scope"), r.integer(json, "generation"),
                strings(json, "retiredSnapshotIds"), strings(json, "retiredVersionDirs"), strings(json, "protectedSnapshotIds"), strings(json, "protectedVersionDirs"),
                records(json, "objects"), strings(json, "completedPlanIds"))
            validateState(state); return state
        }
        fun parseJournal(text: String): Journal {
            val json = PackageMaintenanceManifestReader.json(text.reader())
            require(json.keySet() == setOf("schemaVersion", "kind", "planId", "action", "scope", "graphDigest", "createdAt", "graceMillis", "retirementSnapshotIds", "retirementVersionDirs", "quarantine", "purge", "cancelledObjectIds", "protectedSnapshotIds", "protectedVersionDirs")) { "GC 计划未知/缺字段" }
            val r = PackageMaintenanceManifestReader
            require(r.integer(json, "schemaVersion") == 1L)
            val j = Journal(1, r.string(json, "kind"), r.string(json, "planId"), r.string(json, "action"), r.string(json, "scope"),
                r.string(json, "graphDigest"), r.integer(json, "createdAt"), r.integer(json, "graceMillis"), strings(json, "retirementSnapshotIds"), strings(json, "retirementVersionDirs"),
                records(json, "quarantine"), records(json, "purge"), strings(json, "cancelledObjectIds"), strings(json, "protectedSnapshotIds"), strings(json, "protectedVersionDirs"))
            validateJournal(j); return j
        }
        private fun strings(json: JsonObject, name: String): Set<String> {
            val a = json[name] ?: error("缺数组：$name"); require(a.isJsonArray)
            val values = a.asJsonArray.map { require(it.isJsonPrimitive && it.asJsonPrimitive.isString); it.asString }
            require(values.size == values.toSet().size); return values.toSet()
        }
        private fun records(json: JsonObject, name: String): List<ObjectRecord> {
            val a = json[name] ?: error("缺对象数组：$name"); require(a.isJsonArray)
            val r = PackageMaintenanceManifestReader
            return a.asJsonArray.map { value ->
                val o = value.asJsonObject
                require(o.keySet() == setOf("objectId", "files", "size", "markedAt", "purgeAfter", "planId", "status", "deletedFiles", "deletingPath"))
                val files = o.getAsJsonArray("files").map { f -> val j = f.asJsonObject; require(j.keySet() == setOf("path", "size", "kind")); FileRecord(r.string(j, "path"), r.integer(j, "size"), r.string(j, "kind")) }
                ObjectRecord(r.string(o, "objectId"), files, r.integer(o, "size"), r.integer(o, "markedAt"), r.integer(o, "purgeAfter"), r.string(o, "planId"), r.string(o, "status"), strings(o, "deletedFiles"), r.optionalString(o, "deletingPath"))
            }.also { require(it.map { o -> o.objectId }.toSet().size == it.size) }
        }
        private fun validateScope(scope: String) {
            require(FileSnapshotChainUtil.isSafeRelativePath(scope) && scope.split('/').let { it.size >= 5 && it.takeLast(4).take(2) == listOf(".databackup", "packages") && it.last().toIntOrNull()?.let { u -> u >= 0 } == true }) { "GC scope无效" }
        }
        private fun validateRecord(o: ObjectRecord, scope: String) {
            require(ID.matches(o.objectId) && ID.matches(o.planId) && o.markedAt >= 0 && o.purgeAfter > o.markedAt && o.size > 0)
            require(o.status in setOf("QUARANTINED", "PURGING", "DELETED") && o.files.isNotEmpty() && o.files.size <= 100_000)
            require(o.files.map { it.path }.toSet().size == o.files.size && o.files.fold(0L) { s, f -> Math.addExact(s, f.size) } == o.size)
            o.files.forEach { f -> require(f.path.startsWith("$scope/objects/${o.objectId}/") && f.path.removePrefix("$scope/objects/${o.objectId}/").let { '/' !in it && FileSnapshotChainUtil.isSafeRelativePath(it) } && f.size >= 0 && f.kind in setOf("分卷", "校验")) }
            require(o.deletedFiles.all { p -> o.files.any { it.path == p } } && (o.deletingPath == null || o.files.any { it.path == o.deletingPath } && o.deletingPath !in o.deletedFiles))
            if (o.status == "QUARANTINED") require(o.deletedFiles.isEmpty() && o.deletingPath == null)
            if (o.status == "DELETED") require(o.deletedFiles.size == o.files.size && o.deletingPath == null)
        }
        private fun validateState(s: State) {
            validateScope(s.scope); require(s.schemaVersion == 1 && s.kind == "packages-gc-state" && s.generation >= 0 && s.completedPlanIds.size <= 100_000)
            require((s.retiredSnapshotIds + s.protectedSnapshotIds + s.completedPlanIds).all { ID.matches(it) })
            require((s.retiredVersionDirs + s.protectedVersionDirs).all { FileSnapshotChainUtil.isSafeRelativePath(it) })
            require(s.objects.map { it.objectId }.toSet().size == s.objects.size); s.objects.forEach { validateRecord(it, s.scope) }
        }
        private fun validateJournal(j: Journal) {
            validateScope(j.scope); require(j.schemaVersion == 1 && j.kind == "packages-gc-plan" && ID.matches(j.planId) && j.action in Action.entries.map { it.name } && j.graphDigest.matches(Regex("[a-f0-9]{64}")) && j.createdAt >= 0 && j.graceMillis > 0)
            require((j.retirementSnapshotIds + j.cancelledObjectIds + j.protectedSnapshotIds).all { ID.matches(it) } && (j.retirementVersionDirs + j.protectedVersionDirs).all { FileSnapshotChainUtil.isSafeRelativePath(it) })
            (j.quarantine + j.purge).forEach { validateRecord(it, j.scope) }
        }
    }
}
