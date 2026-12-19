package com.xayah.core.util

import com.google.gson.GsonBuilder
import java.security.MessageDigest
import java.util.UUID

/** Maintenance can write only metadata in a verified local fixture. No archive, MOVE or DELETE API. */
interface PackageRebaseStore : PackageMaintenanceReadStore {
    fun requireIsolation()
    fun writeNewMetadata(path: String, text: String)
    fun replaceHead(path: String, expectedText: String, text: String)
}

/** Manual logical rebase. Old manifests/objects are retained in every outcome. */
class PackageRebaseCoordinator(
    private val store: PackageMaintenanceReadStore,
    private val checkActive: () -> Unit = {},
    private val checkpoint: (String) -> Unit = {},
) {
    data class Document(val path: String, val text: String) {
        val size: Long get() = text.toByteArray(Charsets.UTF_8).size.toLong()
        val sha256: String get() = hash(text)
    }
    data class Observation(val path: String, val size: Long, val sha256: String)
    data class HeadChange(val path: String, val oldText: String, val newText: String)
    data class Plan(
        val planId: String, val request: PackageMaintenancePreview.Request,
        val scope: String, val graphDigest: String, val observations: List<Observation>,
        val documents: List<Document>, val heads: List<HeadChange>,
        val snapshotIds: Set<String>, val objectIds: Set<String>, val metadataDownloadBytes: Long,
        val snapshotCount: Int,
    ) {
        val metadataUploadBytes: Long get() = documents.sumOf { it.size } + heads.sumOf { it.newText.toByteArray().size.toLong() }
        fun renderText(): String = buildString {
            appendLine("实验逻辑 rebase dry-run；真实目录执行锁定；GC/退役/隔离/删除未执行")
            appendLine("触发原因：${request.triggerReason}；计划 ID：$planId；作用域：$scope")
            appendLine("引用快照 $snapshotCount；目标逻辑快照 ${snapshotIds.size}；复用对象 ${objectIds.size}")
            appendLine("新表示：" + documents.filter { it.path.endsWith(".json") && "/representations/" in it.path }.joinToString { it.path.substringAfterLast('/') })
            appendLine("元数据下载 $metadataDownloadBytes B；新清单/成员目录/校验/head 上传 $metadataUploadBytes B（已序列化字节；另有小型事务日志）")
            appendLine("对象内容下载 0 B；对象上传 0 B；移动/复制/删除 0；旧链全部保留；立即释放空间 0 B")
            appendLine("逻辑快照 ID/时间不变；仅切换表示。清单压缩及物理重打包未启用。")
            appendLine("图摘要：$graphDigest；执行前重新建图、内容摘要与对象布局复核。")
            heads.forEach { appendLine("拟切换 head：${it.path}") }
        }
    }
    data class Result(val planId: String, val state: String, val uploadedBytes: Long, val downloadedBytes: Long,
                      val switchedHeads: Int, val reason: String) {
        fun renderText() = "计划 ID：$planId；状态：$state；切换 head $switchedHeads；元数据上传 $uploadedBytes B / 下载 $downloadedBytes B；对象下载/上传 0 B；保留全部旧链；隔离/删除 0。$reason"
    }
    data class Journal(val schemaVersion: Int = 1, val kind: String = "logical-rebase", val state: String,
                       val planId: String, val scope: String, val triggerReason: String,
                       val heads: List<HeadChange>, val documents: List<Observation>,
                       val snapshotIds: Set<String>, val objectIds: Set<String>)

    private var downloaded = 0L
    private var rollingBack = false
    private val observed = linkedMapOf<String, Observation>()
    private val gson = GsonBuilder().disableHtmlEscaping().create()

    fun prepare(request: PackageMaintenancePreview.Request, planId: String = UUID.randomUUID().toString()): Plan {
        require(planId.matches(Regex("[a-zA-Z0-9_-]{1,80}")))
        downloaded = 0
        observed.clear()
        val graph = PackageMaintenancePreview(store, checkActive).preview(request)
        require(graph.complete) { "引用图不完整，零写入：${graph.blockedReasons.joinToString()}" }
        val root = graph.scope
        val headPaths = mutableListOf("$root/${FileSnapshotChainUtil.HEAD_FILE_NAME}")
        val apps = "${request.remote.trimEnd('/')}/apps"
        for (app in store.listDirectory(apps, true).orEmpty()) {
            if (app.name != request.packageName && !app.name.endsWith("_${request.packageName}")) continue
            for (version in store.listDirectory("$apps/${app.name}", true).orEmpty()) {
                val user = "user_${request.userId}"
                if (version.name != user && !version.name.startsWith("$user@")) continue
                val path = "$apps/${app.name}/${version.name}"
                if (store.listDirectory(path, true).orEmpty().any { it.name == FileSnapshotChainUtil.HEAD_FILE_NAME })
                    headPaths += "$path/${FileSnapshotChainUtil.HEAD_FILE_NAME}"
            }
        }
        val oldHeads = headPaths.associateWith { read(it) }
        val global = FileSnapshotChainUtil.parseHead(oldHeads.getValue(headPaths.first())) ?: error("损坏全局head")
        val targets = global.snapshots.filterKeys { it !in global.representations }.values.toSet()
        require(targets.isNotEmpty()) { "当前 head 已是逻辑合并表示，无需重复提交" }
        val docs = linkedMapOf<String, Document>()
        val reps = linkedMapOf<String, String>()
        val objectIds = linkedSetOf<String>()
        fun manifest(id: String): FileSnapshotChainUtil.SnapshotManifest {
            val text = read("$root/${FileSnapshotChainUtil.snapshotRelativePath(id)}")
            return FileSnapshotChainUtil.parseManifest(text)?.takeIf { it.snapshotId == id }
                ?: error("清单缺失/损坏：$id")
        }
        for (sid in targets.sorted()) {
            checkActive()
            val rep = "flat-${planId.take(24)}-${sid.take(80)}"
            val latest = manifest(sid)
            require(latest.archivePrefix == request.packageName)
            val build = PackageLogicalSnapshot.flatten(latest, rep, ::manifest)
            val text = PackageLogicalSnapshot.serializeManifest(build.manifest)
            val path = "$root/representations/$rep.json"
            docs[path] = Document(path, text)
            docs["$root/representations/$rep.sha256"] = Document("$root/representations/$rep.sha256", "${hash(text)}  $rep.json\n")
            for (ref in build.manifest.catalogs) {
                val catalog = build.memberCatalogs.getValue(ref.objectId)
                val content = PackageLogicalSnapshot.serializeCatalog(catalog)
                require(content.toByteArray().size.toLong() == ref.size && hash(content) == ref.sha256)
                val catalogPath = "$root/${ref.path}"
                docs[catalogPath] = Document(catalogPath, content)
            }
            PackageLogicalSnapshot.replayPlan(build.manifest) { build.memberCatalogs[it.objectId] }
            reps[sid] = rep
            objectIds += build.manifest.objects.map { it.objectId }
        }
        val changes = oldHeads.mapNotNull { (path, text) ->
            val head = FileSnapshotChainUtil.parseHead(text) ?: error("损坏版本head：$path")
            val updated = head.representations.toMutableMap()
            head.snapshots.forEach { (type, sid) -> reps[sid]?.let { updated[type] = it } }
            if (updated == head.representations) null else HeadChange(path, text,
                FileSnapshotChainUtil.serializeHead(head.copy(schemaVersion = 2, representations = updated)))
        }
        // Detect same-sized manifest mutations, not merely listing changes.
        val observations = observed.values.toList()
        for (observation in observations) require(hash(read(observation.path)) == observation.sha256) { "预览期间元数据变化：${observation.path}" }
        return Plan(planId, request, root, graph.graphDigest, observations, docs.values.toList(), changes,
            targets, objectIds, Math.addExact(graph.metadataDownloadBytes, downloaded), graph.retainedSnapshotIds.size)
    }

    fun execute(plan: Plan, writer: PackageRebaseStore): Result {
        writer.requireIsolation()
        require(plan.scope == FileSnapshotChainUtil.packagesRoot(plan.request.remote, plan.request.packageName, plan.request.userId))
        val completedPath = "${plan.scope}/maintenance/rebase-${plan.planId}-committed.json"
        val completed = store.openMetadata(completedPath)?.bufferedReader()?.use { it.readText() }
        if (completed != null) {
            val record = parseJournal(completed)
            require(record.state == "COMMITTED" && record.heads == plan.heads)
            verifyDocuments(plan)
            plan.heads.forEach { require(read(it.path) == it.newText) { "已提交事务的head已变化，不能重复提交" } }
            return Result(plan.planId, "COMMITTED", 0, downloaded, 0, "重复请求已确认原提交；未重复上传或切换。")
        }
        val refreshed = prepare(plan.request, plan.planId)
        downloaded = refreshed.metadataDownloadBytes
        require(refreshed.graphDigest == plan.graphDigest && refreshed.observations == plan.observations &&
            refreshed.documents == plan.documents && refreshed.heads == plan.heads) { "计划已失效，重新预览；零写入" }
        var uploaded = 0L
        var switched = 0
        fun write(document: Document) {
            writer.requireIsolation(); checkActive()
            val existing = writer.openMetadata(document.path)?.bufferedReader(Charsets.UTF_8)?.use { it.readText() }
            if (existing != null) require(existing == document.text) { "已有不可变元数据冲突：${document.path}" }
            else {
                try { writer.writeNewMetadata(document.path, document.text) }
                catch (failure: Exception) {
                    // PUT response loss is resolved by exact readback, never a blind second PUT.
                    val actual = writer.openMetadata(document.path)?.bufferedReader(Charsets.UTF_8)?.use { it.readText() }
                    if (actual != document.text) throw failure
                }
                uploaded = Math.addExact(uploaded, document.size)
            }
            require(read(document.path) == document.text) { "上传读回大小/哈希不符：${document.path}" }
        }
        fun journal(state: String) {
            val record = Journal(state = state, planId = plan.planId, scope = plan.scope,
                triggerReason = plan.request.triggerReason, heads = plan.heads,
                documents = plan.documents.map { Observation(it.path, it.size, it.sha256) },
                snapshotIds = plan.snapshotIds, objectIds = plan.objectIds)
            write(Document("${plan.scope}/maintenance/rebase-${plan.planId}-${state.lowercase()}.json", gson.toJson(record)))
        }
        try {
            journal("PLANNED")
            for (document in plan.documents) { write(document); checkpoint("metadata-verified:${document.path}") }
            verifyDocuments(plan)
            journal("PREPARED")
            checkpoint("before-head")
            plan.observations.forEach { require(hash(read(it.path)) == it.sha256) { "执行前引用元数据变化：${it.path}" } }
            journal("SWITCHING")
            for (head in plan.heads) {
                writer.requireIsolation(); checkActive()
                try { writer.replaceHead(head.path, head.oldText, head.newText) }
                catch (failure: Exception) { if (read(head.path) != head.newText) throw failure }
                require(read(head.path) == head.newText) { "head读回失败：${head.path}" }
                switched++
                checkpoint("after-head:${head.path}")
            }
            verifyDocuments(plan)
            plan.heads.forEach { require(read(it.path) == it.newText) { "提交后head变化：${it.path}" } }
            journal("COMMITTED")
            return Result(plan.planId, "COMMITTED", uploaded, downloaded, switched, "新表示及校验已读回验证；恢复比对属于独立验收步骤。")
        } catch (failure: Exception) {
            rollingBack = true
            var rollbackFailure: Exception? = null
            for (head in plan.heads.asReversed()) try {
                val actual = read(head.path)
                if (actual == head.newText) writer.replaceHead(head.path, actual, head.oldText)
                else require(actual == head.oldText) { "发现无关head，停止覆盖：${head.path}" }
                require(read(head.path) == head.oldText)
            } catch (error: Exception) { rollbackFailure = error }
            try { journal(if (rollbackFailure == null) "ROLLED_BACK" else "UNKNOWN") } catch (_: Exception) { }
            rollingBack = false
            throw SnapshotStoreException("计划 ${plan.planId} ${if (rollbackFailure == null) "已回滚" else "待恢复"}；保留全部旧链；失败对象/原因：${failure.message}; ${rollbackFailure?.message.orEmpty()}")
        }
    }

    /** Explicit recovery after a process termination. Only recorded old/new heads may be replaced. */
    fun recover(journal: Journal, writer: PackageRebaseStore): Result {
        writer.requireIsolation()
        validateJournal(journal)
        require(journal.state in setOf("PLANNED", "PREPARED", "SWITCHING", "UNKNOWN"))
        var count = 0
        for (head in journal.heads.asReversed()) {
            val actual = read(head.path)
            if (actual == head.newText) { writer.replaceHead(head.path, actual, head.oldText); count++ }
            else require(actual == head.oldText) { "恢复遇到无关head，停止覆盖：${head.path}" }
            require(read(head.path) == head.oldText)
        }
        val record = journal.copy(state = "ROLLED_BACK")
        val text = gson.toJson(record)
        val path = "${journal.scope}/maintenance/rebase-${journal.planId}-rolled_back.json"
        val existing = writer.openMetadata(path)?.bufferedReader()?.use { it.readText() }
        if (existing == null) writer.writeNewMetadata(path, text) else require(existing == text)
        require(read(path) == text)
        return Result(journal.planId, "ROLLED_BACK", text.toByteArray().size.toLong(), downloaded, count, "进程终止事务已恢复旧head；未提交元数据保留为可识别孤儿。")
    }

    fun parseJournal(text: String): Journal {
        val json = PackageMaintenanceManifestReader.json(text.reader())
        require(json.keySet() == setOf("schemaVersion", "kind", "state", "planId", "scope", "triggerReason", "heads", "documents", "snapshotIds", "objectIds"))
        return gson.fromJson(json, Journal::class.java).also(::validateJournal)
    }

    fun pending(scope: String): List<Journal> {
        val entries = store.listDirectory("$scope/maintenance", true).orEmpty()
        val records = entries.filter { it.name.startsWith("rebase-") && it.name.endsWith(".json") }.map { entry ->
            require(!entry.isDirectory && entry.size in 1..512L * 1024 * 1024)
            parseJournal(read("$scope/maintenance/${entry.name}")).also {
                require(it.scope == scope && entry.name == "rebase-${it.planId}-${it.state.lowercase()}.json")
            }
        }
        return records.groupBy { it.planId }.mapNotNull { (_, versions) ->
            if (versions.any { it.state in setOf("COMMITTED", "ROLLED_BACK") }) null
            else versions.maxBy { listOf("PLANNED", "PREPARED", "SWITCHING", "UNKNOWN").indexOf(it.state) }
        }
    }

    private fun validateJournal(j: Journal) {
        require(j.schemaVersion == 1 && j.kind == "logical-rebase" && j.planId.matches(Regex("[A-Za-z0-9_-]{1,80}")))
        require(j.state in setOf("PLANNED", "PREPARED", "SWITCHING", "COMMITTED", "ROLLED_BACK", "UNKNOWN"))
        require(j.scope.substringBefore('/') in setOf("codex-phase3-isolated", "codex-phase4-isolated") &&
            j.scope.substringAfter('/').startsWith(".databackup/packages/") && FileSnapshotChainUtil.isSafeRelativePath(j.scope))
        require(j.heads.isNotEmpty() && j.heads.map { it.path }.distinct().size == j.heads.size)
        val scopeParts = j.scope.split('/')
        val remote = scopeParts.first()
        val pkg = scopeParts[3]
        val user = scopeParts[4]
        for (head in j.heads) {
            require(head.path == "${j.scope}/${FileSnapshotChainUtil.HEAD_FILE_NAME}" ||
                (head.path.startsWith("$remote/apps/") && head.path.substringAfter("$remote/apps/").substringBefore('/').let { it == pkg || it.endsWith("_$pkg") } &&
                    head.path.substringBeforeLast('/').substringAfterLast('/').matches(Regex("user_$user(?:@[0-9]+)?")) && head.path.endsWith("/${FileSnapshotChainUtil.HEAD_FILE_NAME}")))
            val old = FileSnapshotChainUtil.parseHead(head.oldText) ?: error("journal旧head损坏")
            val new = FileSnapshotChainUtil.parseHead(head.newText) ?: error("journal新head损坏")
            require(old.snapshots == new.snapshots && new.schemaVersion == 2)
        }
        for (doc in j.documents) require(doc.path.startsWith("${j.scope}/") && FileSnapshotChainUtil.isSafeRelativePath(doc.path) && doc.size >= 0 && doc.sha256.matches(Regex("[a-f0-9]{64}")))
        require(j.snapshotIds.all { it.matches(Regex("[A-Za-z0-9._-]{1,128}")) } && j.objectIds.all { it.matches(Regex("[A-Za-z0-9._-]{1,128}")) })
    }

    private fun verifyDocuments(plan: Plan) {
        val texts = plan.documents.associate { document ->
            val actual = read(document.path)
            require(actual == document.text && hash(actual) == document.sha256) { "新元数据校验失败：${document.path}" }
            document.path to actual
        }
        for (document in plan.documents.filter { "/representations/" in it.path && it.path.endsWith(".json") }) {
            val m = PackageLogicalSnapshot.parseManifest(texts.getValue(document.path)) ?: error("新清单不可解析：${document.path}")
            PackageLogicalSnapshot.replayPlan(m) { ref -> PackageLogicalSnapshot.parseCatalog(texts.getValue("${plan.scope}/${ref.path}")) }
            for (obj in m.objects) {
                val files = store.listDirectory("${plan.scope}/objects/${obj.objectId}", true) ?: error("对象缺失：${obj.objectId}")
                require(files.map { it.name }.toSet() == obj.parts.map { it.name }.toSet() + "${obj.archiveName}.md5" && files.none { it.isDirectory })
                obj.parts.forEach { part -> require(files.single { it.name == part.name }.size == part.size) { "分卷大小不符：${obj.objectId}/${part.name}" } }
                require(files.single { it.name.endsWith(".md5") }.size > 0)
            }
        }
    }

    private fun read(path: String): String {
        if (!rollingBack) checkActive()
        val input = store.openMetadata(path) ?: error("元数据缺失：$path")
        val bytes = input.use { stream ->
            val out = java.io.ByteArrayOutputStream()
            val buffer = ByteArray(16 * 1024)
            while (true) {
                if (!rollingBack) checkActive(); val n = stream.read(buffer); if (n < 0) break
                require(out.size().toLong() + n <= 512L * 1024 * 1024) { "元数据超过512MiB：$path" }
                out.write(buffer, 0, n)
            }
            out.toByteArray()
        }
        downloaded = Math.addExact(downloaded, bytes.size.toLong())
        val text = Charsets.UTF_8.newDecoder().onMalformedInput(java.nio.charset.CodingErrorAction.REPORT)
            .onUnmappableCharacter(java.nio.charset.CodingErrorAction.REPORT).decode(java.nio.ByteBuffer.wrap(bytes)).toString()
        observed[path] = Observation(path, bytes.size.toLong(), hash(text))
        return text
    }

    companion object {
        private fun hash(text: String) = MessageDigest.getInstance("SHA-256").digest(text.toByteArray(Charsets.UTF_8)).joinToString("") { "%02x".format(it) }
    }
}
