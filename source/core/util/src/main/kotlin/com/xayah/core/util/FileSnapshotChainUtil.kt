package com.xayah.core.util

import com.google.gson.Gson
import com.google.gson.GsonBuilder
import com.google.gson.JsonArray
import com.google.gson.JsonElement
import com.google.gson.JsonObject
import com.google.gson.JsonParser
import com.google.gson.stream.JsonReader
import com.google.gson.stream.JsonToken
import com.google.gson.stream.JsonWriter
import java.io.Reader
import java.io.StringWriter
import java.io.Writer

/** The provider has already validated ascending path order; avoids rereading a disk-backed list to sort it. */
interface PathSortedSnapshotEntries

/**
 * 文件级增量备份的纯逻辑核心。
 *
 * 设计约束：
 * - 快照清单是唯一提交点，引用不可变的基础包/增量包对象；对象绝不原地修改。
 * - 清单/对象引用必须严格解析和校验，任何缺字段、非法路径或坏引用都拒绝，调用方保守回退全量。
 * - diff 只决定“哪些条目需要重新打包”；权限/属主等元数据变化由完整 entries 携带，不重打文件内容。
 */
object FileSnapshotChainUtil {
    const val SCHEMA_VERSION = 1
    const val HEAD_FILE_NAME = ".incremental-head.json"
    const val DATA_ROOT_DIR = ".databackup"
    const val OBJECTS_DIR = "objects"
    const val SNAPSHOTS_DIR = "snapshots"
    const val PART_INFIX = ".part."

    private val ID_REGEX = Regex("^(?!\\.{1,2}$)[A-Za-z0-9._-]{1,128}$")
    private val MD5_REGEX = Regex("^[0-9a-fA-F]{32}$")
    private val SHA256_REGEX = Regex("^[0-9a-f]{64}$")
    private val DATA_TYPE_REGEX = Regex("^[a-z0-9_]{1,64}$")
    private val gson: Gson = GsonBuilder().disableHtmlEscaping().create()

    enum class EntryType { FILE, DIR, SYMLINK }

    data class SnapshotEntry(
        val path: String,
        val type: EntryType,
        val size: Long = 0L,
        val mtime: Long = 0L,
        val mode: Int = 0,
        val uid: Int = -1,
        val gid: Int = -1,
        val symlinkTarget: String? = null,
        /** 文件内容 SHA-256（64 位小写十六进制）；FILE 必填，DIR/SYMLINK 必须为 null。 */
        val contentSha256: String? = null,
        val dev: Long = -1L,
        val inode: Long = -1L,
        val mtimeNanos: Long = -1L,
    )

    data class ObjectPart(
        val name: String,
        val size: Long,
    )

    data class SnapshotObject(
        val objectId: String,
        val archiveName: String,
        val md5: String,
        val totalSize: Long,
        val parts: List<ObjectPart>,
    )

    data class SnapshotMove(
        val from: String,
        val to: String,
    )

    /**
     * 一步增量。object 为 null 表示这一步只有 move/tombstone（例如只改名/删除，或只改权限），
     * 不产生也不上传新的归档内容。
     */
    data class DeltaStep(
        val sequence: Int,
        val `object`: SnapshotObject? = null,
        val tombstones: List<String> = emptyList(),
        val moves: List<SnapshotMove> = emptyList(),
    )

    data class SnapshotManifest(
        val schemaVersion: Int = SCHEMA_VERSION,
        val snapshotId: String,
        val dataType: String,
        val createdAt: Long,
        val parentSnapshotId: String? = null,
        val archivePrefix: String,
        val compressionType: String,
        val exclusionList: List<String> = emptyList(),
        val base: SnapshotObject,
        val deltaSteps: List<DeltaStep> = emptyList(),
        val entries: List<SnapshotEntry> = emptyList(),
        // Optional for old v1 manifests. Enables a single directory listing to check the whole lineage.
        val ancestorIds: List<String>? = null,
    )

    data class SnapshotHead(
        val schemaVersion: Int = SCHEMA_VERSION,
        val snapshots: Map<String, String> = emptyMap(),
        /** Logical snapshot type -> standalone v2 representation; absent means legacy v1. */
        val representations: Map<String, String> = emptyMap(),
    )

    data class SnapshotDiff(
        val packedEntries: List<SnapshotEntry>,
        val moves: List<SnapshotMove>,
        val tombstones: List<String>,
        val newDirectories: List<String>,
        val metadataOnlyPaths: List<String>,
        val addedPaths: List<String>,
        val changedPaths: List<String>,
        val deletedPaths: List<String>,
        val renamedToPaths: List<String>,
        val unchangedPaths: List<String>,
    )

    data class ObjectValidation(
        val ok: Boolean,
        val errors: List<String>,
    )

    /** 完整指纹（包含内容、权限、属主、时间）；用于“是否完全没变”的判定与调试。 */
    fun fullFingerprint(entry: SnapshotEntry): String = buildString {
        append(contentFingerprint(entry))
        append('|').append(entry.mode)
        append('|').append(entry.uid)
        append('|').append(entry.gid)
        append('|').append(entry.mtime)
    }

    /** 内容指纹：只有它变化才需要重新打包文件内容；目录不打包内容。 */
    fun contentFingerprint(entry: SnapshotEntry): String = when (entry.type) {
        EntryType.FILE -> "FILE|${entry.size}|${entry.contentSha256.orEmpty()}"
        EntryType.DIR -> "DIR"
        EntryType.SYMLINK -> "SYMLINK|${entry.symlinkTarget.orEmpty()}"
    }

    /** 元数据指纹：权限/属主/时间变化不触发内容重打包，但必须在快照 entries 中保留。 */
    fun metadataFingerprint(entry: SnapshotEntry): String =
        "${entry.mode}|${entry.uid}|${entry.gid}|${entry.mtime}"

    private fun isSortedByPath(entries: List<SnapshotEntry>): Boolean {
        for (i in 1 until entries.size) {
            if (entries[i - 1].path > entries[i].path) return false
        }
        return true
    }

    /**
     * 两路归并 diff：当 [previous] 与 [current] 已按路径升序排列时（扫描结果与规范清单均满足），
     * 零 HashMap、零全量交集副本，直接双指针线性扫描，避免 81 万文件量级下 OOM。
     */
    fun diff(previous: List<SnapshotEntry>, current: List<SnapshotEntry>): SnapshotDiff {
        val sortedPrev = if (isSortedByPath(previous)) previous else previous.sortedBy { it.path }
        val sortedCurr = if (isSortedByPath(current)) current else current.sortedBy { it.path }

        val packed = mutableListOf<SnapshotEntry>()
        val moves = mutableListOf<SnapshotMove>()
        val tombstones = mutableListOf<String>()
        val newDirs = mutableListOf<String>()
        val metadataOnly = mutableListOf<String>()
        val added = mutableListOf<String>()
        val changed = mutableListOf<String>()
        val deleted = mutableListOf<String>()
        val renamedTo = mutableListOf<String>()
        val unchanged = mutableListOf<String>()

        val missingOld = mutableListOf<SnapshotEntry>()
        val newPaths = mutableListOf<SnapshotEntry>()

        // 1) 双指针归并同路径比较：内容变化才打包；只改 mode/uid/gid/mtime 只更新 entries。
        var i = 0
        var j = 0
        while (i < sortedPrev.size && j < sortedCurr.size) {
            val a = sortedPrev[i]
            val b = sortedCurr[j]
            val cmp = a.path.compareTo(b.path)
            when {
                cmp < 0 -> {
                    missingOld += a
                    i++
                }
                cmp > 0 -> {
                    newPaths += b
                    j++
                }
                else -> {
                    val path = a.path
                    if (a.type != b.type) {
                        // 同路径类型改变必须先删除旧节点，再恢复新节点，避免 tar 解包冲突。
                        tombstones += path
                        deleted += path
                        changed += path
                        if (b.type == EntryType.DIR) newDirs += path else packed += b
                    } else if (contentFingerprint(a) != contentFingerprint(b)) {
                        changed += path
                        if (b.type != EntryType.DIR) packed += b
                    } else if (metadataFingerprint(a) != metadataFingerprint(b)) {
                        metadataOnly += path
                    } else {
                        unchanged += path
                    }
                    i++
                    j++
                }
            }
        }
        while (i < sortedPrev.size) {
            missingOld += sortedPrev[i++]
        }
        while (j < sortedCurr.size) {
            newPaths += sortedCurr[j++]
        }

        // 2) 改名：仅使用 dev+inode 且一一对应，避免硬链接/未知 inode 误判。
        val oldByInode = missingOld.filter { it.hasIdentity() }.groupBy { it.identityKey() }
        val newByInode = newPaths.filter { it.hasIdentity() }.groupBy { it.identityKey() }
        val pairedOld = mutableSetOf<String>()
        val pairedNew = mutableSetOf<String>()
        oldByInode.keys.intersect(newByInode.keys).sorted().forEach { key ->
            val olds = oldByInode.getValue(key)
            val news = newByInode.getValue(key)
            if (olds.size == 1 && news.size == 1) {
                val a = olds.single()
                val b = news.single()
                pairedOld += a.path
                pairedNew += b.path
                moves += SnapshotMove(from = a.path, to = b.path)
                renamedTo += b.path
                if (b.type == EntryType.DIR) {
                    // 目录本身不打包；目录内的文件仍会各自通过 inode 识别为 move 或被列为新增。
                } else if (contentFingerprint(a) != contentFingerprint(b)) {
                    packed += b
                    changed += b.path
                } else if (metadataFingerprint(a) != metadataFingerprint(b)) {
                    metadataOnly += b.path
                }
            }
        }

        missingOld.filter { it.path !in pairedOld }.forEach {
            deleted += it.path
            tombstones += it.path
        }
        newPaths.filter { it.path !in pairedNew }.forEach {
            if (it.type == EntryType.DIR) {
                newDirs += it.path
                added += it.path
            } else {
                added += it.path
                packed += it
            }
        }

        return SnapshotDiff(
            packedEntries = packed.sortedBy { it.path },
            moves = moves.sortedWith(compareBy({ it.from }, { it.to })),
            tombstones = tombstones.distinct().sorted(),
            newDirectories = newDirs.distinct().sorted(),
            metadataOnlyPaths = metadataOnly.distinct().sorted(),
            addedPaths = added.distinct().sorted(),
            changedPaths = changed.distinct().sorted(),
            deletedPaths = deleted.distinct().sorted(),
            renamedToPaths = renamedTo.distinct().sorted(),
            unchangedPaths = unchanged.distinct().sorted(),
        )
    }

    /**
     * 将路径集合按一次 move 重写，再应用 tombstone。用于纯逻辑单测及恢复计划校验；
     * 真实恢复由 RootService 对文件系统执行同一顺序：move -> tombstone -> 解压增量。
     */
    fun applyPathOperations(
        paths: Set<String>,
        moves: List<SnapshotMove>,
        tombstones: List<String>,
    ): Set<String> {
        val result = paths.toMutableSet()
        moves.forEach { move ->
            val moved = result.filter { it == move.from || it.startsWith("${move.from}/") }
            moved.forEach { oldPath ->
                result.remove(oldPath)
                result.add(move.to + oldPath.removePrefix(move.from))
            }
        }
        tombstones.forEach { dead ->
            result.removeIf { it == dead || it.startsWith("$dead/") }
        }
        return result
    }

    fun md5Token(text: String?): String? {
        val token = text?.trim()?.substringBefore(' ')?.substringBefore('\t')?.trim()?.lowercase() ?: return null
        return token.takeIf { MD5_REGEX.matches(it) }
    }

    /** Small callers can still request a String; production publication writes to a file-backed Writer. */
    fun serializeManifest(manifest: SnapshotManifest): String = StringWriter().also { writeManifest(manifest, it) }.toString()

    /** Gson's adapter emits one entry at a time, without a complete JSON String or UTF-8 byte array. */
    fun writeManifest(manifest: SnapshotManifest, writer: Writer) {
        val json = gson.newJsonWriter(writer)
        gson.toJson(canonical(manifest), SnapshotManifest::class.java, json)
        json.flush()
    }

    /**
     * O(1) 内存流式重写 v1 清单中的指定 [SnapshotObject]（仅替换 `base` 或 `deltaSteps[*].object` 中
     * `objectId` 匹配者，其余 80 万级 `entries` 逐 token 透传不落堆）。返回是否命中并替换。
     */
    fun rewriteManifestObjectStreaming(
        reader: Reader,
        writer: Writer,
        updated: SnapshotObject,
    ): Boolean {
        val input = JsonReader(reader).apply { isLenient = false }
        val output = gson.newJsonWriter(writer)
        var replaced = false
        input.beginObject()
        output.beginObject()
        while (input.hasNext()) {
            val fieldName = input.nextName()
            output.name(fieldName)
            when (fieldName) {
                "base" -> {
                    val existing = JsonParser.parseReader(input).asObjectOrNull()?.toSnapshotObject()
                        ?: throw IllegalArgumentException("Invalid base object in manifest")
                    if (existing.objectId == updated.objectId) {
                        gson.toJson(updated, SnapshotObject::class.java, output)
                        replaced = true
                    } else {
                        gson.toJson(existing, SnapshotObject::class.java, output)
                    }
                }
                "deltaSteps" -> {
                    input.beginArray()
                    output.beginArray()
                    while (input.hasNext()) {
                        input.beginObject()
                        output.beginObject()
                        while (input.hasNext()) {
                            val stepField = input.nextName()
                            output.name(stepField)
                            if (stepField == "object" && input.peek() != JsonToken.NULL) {
                                val existing = JsonParser.parseReader(input).asObjectOrNull()?.toSnapshotObject()
                                    ?: throw IllegalArgumentException("Invalid delta object in manifest")
                                if (existing.objectId == updated.objectId) {
                                    gson.toJson(updated, SnapshotObject::class.java, output)
                                    replaced = true
                                } else {
                                    gson.toJson(existing, SnapshotObject::class.java, output)
                                }
                            } else {
                                copyJsonValue(input, output)
                            }
                        }
                        input.endObject()
                        output.endObject()
                    }
                    input.endArray()
                    output.endArray()
                }
                else -> copyJsonValue(input, output)
            }
        }
        input.endObject()
        output.endObject()
        if (input.peek() != JsonToken.END_DOCUMENT) {
            throw IllegalArgumentException("Trailing JSON token in manifest")
        }
        output.flush()
        return replaced
    }

    internal fun copyJsonValue(input: JsonReader, output: JsonWriter) {
        when (input.peek()) {
            JsonToken.BEGIN_OBJECT -> {
                input.beginObject()
                output.beginObject()
                while (input.hasNext()) {
                    output.name(input.nextName())
                    copyJsonValue(input, output)
                }
                input.endObject()
                output.endObject()
            }
            JsonToken.BEGIN_ARRAY -> {
                input.beginArray()
                output.beginArray()
                while (input.hasNext()) {
                    copyJsonValue(input, output)
                }
                input.endArray()
                output.endArray()
            }
            JsonToken.STRING -> output.value(input.nextString())
            JsonToken.NUMBER -> output.jsonValue(input.nextString())
            JsonToken.BOOLEAN -> output.value(input.nextBoolean())
            JsonToken.NULL -> {
                input.nextNull()
                output.nullValue()
            }
            else -> throw IllegalArgumentException("Unexpected JSON token: ${input.peek()}")
        }
    }

    // Scanner results are already ordered. Legacy manifests may be unordered; sort references only in that case.
    fun sortedEntriesByPath(entries: List<SnapshotEntry>): List<SnapshotEntry> {
        if (entries is PathSortedSnapshotEntries) return entries
        for (index in 1 until entries.size) {
            if (entries[index - 1].path > entries[index].path) return entries.sortedBy { it.path }
        }
        return entries
    }

    fun canonical(manifest: SnapshotManifest): SnapshotManifest =
        manifest.copy(
            deltaSteps = manifest.deltaSteps.map { step ->
                step.copy(
                    tombstones = step.tombstones.distinct().sorted(),
                    moves = step.moves.sortedWith(compareBy({ it.from }, { it.to })),
                )
            },
            entries = sortedEntriesByPath(manifest.entries),
        )

    fun parseManifest(text: String?): SnapshotManifest? = text?.reader()?.use(::readManifest)

    // 逐条解析完整文件树，避免大型应用在内存中同时保留整份 JSON 树和所有条目。
    fun readManifest(reader: Reader): SnapshotManifest? {
        val input = JsonReader(reader).apply { isLenient = false }
        return try {
            val root = JsonObject()
            val entries = mutableListOf<SnapshotEntry>()
            val fields = mutableSetOf<String>()
            input.beginObject()
            while (input.hasNext()) {
                val name = input.nextName()
                if (!fields.add(name)) return null
                if (name == "entries") {
                input.beginArray()
                while (input.hasNext()) {
                    entries += JsonParser.parseReader(input).asObjectOrNull()?.toSnapshotEntry() ?: return null
                }
                input.endArray()
            } else {
                root.add(name, JsonParser.parseReader(input))
            }
        }
        input.endObject()
        if ("entries" !in fields || input.peek() != JsonToken.END_DOCUMENT) return null
        val manifest = SnapshotManifest(
            schemaVersion = root.reqInt("schemaVersion"),
            snapshotId = root.reqString("snapshotId"),
            dataType = root.reqString("dataType"),
            createdAt = root.reqLong("createdAt"),
            parentSnapshotId = root.optString("parentSnapshotId"),
            archivePrefix = root.reqString("archivePrefix"),
            compressionType = root.reqString("compressionType"),
            exclusionList = root.optStringList("exclusionList"),
            base = root.reqObject("base").toSnapshotObject() ?: return null,
            deltaSteps = root.reqArray("deltaSteps").map { it.asObjectOrNull()?.toDeltaStep() ?: return null },
            entries = entries,
            ancestorIds = if ("ancestorIds" in fields) root.reqArray("ancestorIds").map {
                it.asStringOrNull() ?: error("Invalid ancestor id")
            } else null,
        )
            manifest.takeIf { validateManifest(it).ok }
        } catch (_: com.google.gson.stream.MalformedJsonException) {
            null
        } catch (io: java.io.IOException) {
            throw io
        } catch (_: Exception) {
            null
        }
    }

    fun serializeHead(head: SnapshotHead): String {
        require(validateHead(head).ok) { "Invalid snapshot head" }
        val root = JsonObject()
        root.addProperty("schemaVersion", head.schemaVersion)
        root.add("snapshots", gson.toJsonTree(head.snapshots.toSortedMap()))
        if (head.schemaVersion == 2) root.add("representations", gson.toJsonTree(head.representations.toSortedMap()))
        return gson.toJson(root)
    }

    fun parseHead(text: String?): SnapshotHead? = runCatching {
        if (text.isNullOrBlank()) return null
        val input = JsonReader(text.reader()).apply { isLenient = false }
        val fields = mutableSetOf<String>()
        var schema: Int? = null
        var snapshots: Map<String, String>? = null
        var representations = emptyMap<String, String>()
        fun readMap(): Map<String, String> {
            val result = linkedMapOf<String, String>()
            input.beginObject()
            while (input.hasNext()) {
                val key = input.nextName()
                require(key !in result && input.peek() == JsonToken.STRING) { "Invalid/duplicate head reference" }
                result[key] = input.nextString()
            }
            input.endObject()
            return result
        }
        input.beginObject()
        while (input.hasNext()) {
            val key = input.nextName()
            require(key in setOf("schemaVersion", "snapshots", "representations") && fields.add(key)) { "Unknown/duplicate head field" }
            when (key) {
                "schemaVersion" -> {
                    require(input.peek() == JsonToken.NUMBER)
                    val token = input.nextString()
                    require(token.matches(Regex("-?(0|[1-9][0-9]*)")))
                    schema = token.toIntOrNull() ?: error("Head schema overflow")
                }
                "snapshots" -> snapshots = readMap()
                "representations" -> representations = readMap()
            }
        }
        input.endObject()
        require(schema != null && snapshots != null && input.peek() == JsonToken.END_DOCUMENT &&
            (schema != 2 || "representations" in fields)) { "Incomplete/trailing head" }
        val head = SnapshotHead(schemaVersion = schema!!, snapshots = snapshots!!, representations = representations)
        head.takeIf { validateHead(it).ok }
    }.getOrNull()

    fun validateManifest(manifest: SnapshotManifest): ObjectValidation {
        val errors = mutableListOf<String>()
        if (manifest.schemaVersion != SCHEMA_VERSION) errors += "unsupported schemaVersion=${manifest.schemaVersion}"
        if (!ID_REGEX.matches(manifest.snapshotId)) errors += "invalid snapshotId"
        if (manifest.parentSnapshotId != null) {
            if (!ID_REGEX.matches(manifest.parentSnapshotId)) errors += "invalid parentSnapshotId"
            if (manifest.parentSnapshotId == manifest.snapshotId) errors += "parentSnapshotId equals snapshotId"
        }
        manifest.ancestorIds?.let { ids ->
            if (ids.any { !ID_REGEX.matches(it) || it == manifest.snapshotId } ||
                ids.toSet().size != ids.size || ids.lastOrNull() != manifest.parentSnapshotId ||
                ids.size != manifest.deltaSteps.size
            ) errors += "invalid ancestorIds"
        }
        if (!DATA_TYPE_REGEX.matches(manifest.dataType)) errors += "invalid dataType"
        if (manifest.createdAt <= 0L) errors += "invalid createdAt"
        if (!isSafeRelativePath(manifest.archivePrefix)) errors += "invalid archivePrefix"
        if (manifest.compressionType !in setOf("TAR", "ZSTD", "LZ4")) errors += "invalid compressionType"

        val allObjects = mutableListOf<SnapshotObject>()
        allObjects += manifest.base
        manifest.deltaSteps.forEachIndexed { index, step ->
            if (step.sequence != index + 1) errors += "deltaSteps[$index].sequence=${step.sequence}"
            step.`object`?.let { allObjects += it }
            step.tombstones.forEach { if (!isSafeRelativePath(it)) errors += "invalid tombstone path" }
            step.moves.forEach {
                if (!isSafeRelativePath(it.from) || !isSafeRelativePath(it.to)) errors += "invalid move path"
                if (it.from == it.to) errors += "move from equals to"
            }
        }
        val objectIds = allObjects.map { it.objectId }
        if (objectIds.size != objectIds.toSet().size) errors += "duplicate object reference in chain"
        allObjects.forEach { validateObject(it, manifest.compressionType, errors) }

        val orderedEntries = sortedEntriesByPath(manifest.entries)
        var previousPath: String? = null
        for (entry in orderedEntries) {
            if (entry.path == previousPath) {
                errors += "duplicate entry path"
                break
            }
            previousPath = entry.path
        }
        manifest.entries.forEach { entry ->
            if (!isSafeRelativePath(entry.path)) errors += "invalid entry path=${entry.path}"
            if (entry.type == EntryType.SYMLINK && entry.symlinkTarget.isNullOrEmpty()) errors += "symlink missing target=${entry.path}"
            if (entry.type == EntryType.SYMLINK && entry.symlinkTarget?.contains('\u0000') == true) errors += "symlink target contains NUL=${entry.path}"
            if (entry.type != EntryType.SYMLINK && !entry.symlinkTarget.isNullOrEmpty()) errors += "non-symlink has target=${entry.path}"
            if (entry.mtimeNanos !in -1L..999999999L) errors += "invalid mtimeNanos"
            if (entry.size < 0L) errors += "negative entry size=${entry.path}"
            if (entry.type == EntryType.FILE) {
                if (entry.contentSha256 == null || !SHA256_REGEX.matches(entry.contentSha256)) {
                    errors += "invalid file contentSha256=${entry.path}"
                }
            } else if (entry.contentSha256 != null) {
                errors += "non-file has contentSha256=${entry.path}"
            }
        }
        return ObjectValidation(errors.isEmpty(), errors)
    }

    fun validateHead(head: SnapshotHead): ObjectValidation {
        val errors = mutableListOf<String>()
        if (head.schemaVersion !in setOf(SCHEMA_VERSION, 2)) errors += "unsupported schemaVersion=${head.schemaVersion}"
        if (head.schemaVersion == SCHEMA_VERSION && head.representations.isNotEmpty()) errors += "v1 head has representations"
        head.snapshots.forEach { (type, snapshotId) ->
            if (!DATA_TYPE_REGEX.matches(type)) errors += "invalid snapshot type=$type"
            if (!ID_REGEX.matches(snapshotId)) errors += "invalid snapshotId for type=$type"
        }
        head.representations.forEach { (type, representationId) ->
            if (type !in head.snapshots || !DATA_TYPE_REGEX.matches(type) || !ID_REGEX.matches(representationId)) {
                errors += "invalid representation for type=$type"
            }
        }
        return ObjectValidation(errors.isEmpty(), errors)
    }

    /** 严格校验云端对象目录里的文件集合、每卷大小及 .md5 sidecar。 */
    fun validateObjectAgainstRemote(
        obj: SnapshotObject,
        remoteFileSizes: Map<String, Long>,
        md5SidecarText: String?,
        compressionType: String,
    ): ObjectValidation {
        val errors = mutableListOf<String>()
        validateObject(obj, compressionType, errors)
        val expected = obj.parts.associate { it.name to it.size }
        val relevant = remoteFileSizes.filterKeys { it == obj.archiveName || it.startsWith("${obj.archiveName}$PART_INFIX") }
        if (relevant.keys != expected.keys) {
            val missing = expected.keys - relevant.keys
            val extra = relevant.keys - expected.keys
            if (missing.isNotEmpty()) errors += "missing parts: ${missing.sorted().joinToString(",")}"
            if (extra.isNotEmpty()) errors += "unexpected parts: ${extra.sorted().joinToString(",")}"
        }
        expected.forEach { (name, size) ->
            val actual = relevant[name]
            if (actual != null && actual != size) errors += "part size mismatch: $name expected=$size actual=$actual"
        }
        val sidecar = md5Token(md5SidecarText)
        if (sidecar == null) errors += "missing/invalid md5 sidecar"
        else if (!sidecar.equals(obj.md5, ignoreCase = true)) errors += "md5 sidecar mismatch"
        return ObjectValidation(errors.isEmpty(), errors)
    }

    fun verifyLocalObject(obj: SnapshotObject, partSizes: Map<String, Long>, fullMd5: String?): ObjectValidation {
        val errors = mutableListOf<String>()
        val expected = obj.parts.associate { it.name to it.size }
        if (partSizes.keys != expected.keys) errors += "local part set mismatch"
        expected.forEach { (name, size) ->
            if (partSizes[name] != size) errors += "local part size mismatch: $name"
        }
        if (fullMd5 == null || !fullMd5.equals(obj.md5, ignoreCase = true)) errors += "local md5 mismatch"
        return ObjectValidation(errors.isEmpty(), errors)
    }

    fun referencedObjectIds(manifests: Collection<SnapshotManifest>): Set<String> =
        manifests.flatMap { chainObjectIds(it) }.toSet()

    fun chainObjectIds(manifest: SnapshotManifest): List<String> =
        listOf(manifest.base.objectId) + manifest.deltaSteps.mapNotNull { it.`object`?.objectId }

    /** 引用计数 GC：只返回未被任何给定快照引用的对象；被任一历史快照引用的对象永不进入删除集。 */
    fun unreferencedObjects(allObjectIds: Collection<String>, manifests: Collection<SnapshotManifest>): Set<String> {
        val referenced = referencedObjectIds(manifests)
        return allObjectIds.toSet() - referenced
    }

    fun shouldRebase(deltaCount: Int, chainBytes: Long, maxDeltaCount: Int, maxDeltaBytes: Long): Boolean =
        (maxDeltaCount > 0 && deltaCount >= maxDeltaCount) ||
            (maxDeltaBytes > 0L && chainBytes >= maxDeltaBytes)

    fun objectRelativePath(objectId: String): String {
        require(ID_REGEX.matches(objectId))
        return "$OBJECTS_DIR/$objectId"
    }
    fun snapshotRelativePath(snapshotId: String): String {
        require(ID_REGEX.matches(snapshotId))
        return "$SNAPSHOTS_DIR/$snapshotId.json"
    }

    fun packagesRoot(remote: String, packageName: String, userId: Int): String {
        require(userId >= 0 && packageName.matches(Regex("[a-zA-Z0-9_]+(?:[.][a-zA-Z0-9_]+)*")))
        return "${remote.trimEnd('/')}/$DATA_ROOT_DIR/packages/$packageName/$userId"
    }
    fun headRelativePath(): String = HEAD_FILE_NAME

    fun objectIdForSnapshot(snapshotId: String, suffix: String = "base"): String = "${snapshotId}_$suffix"

    fun isSafeRelativePath(path: String): Boolean {
        if (path.isEmpty() || path.startsWith('/') || path.endsWith('/') || path.contains('\\') || path.contains('\u0000')) return false
        if (path.length >= 2 && path[0].isLetter() && path[1] == ':') return false
        return path.split('/').all { it.isNotEmpty() && it != "." && it != ".." }
    }

    private fun validateObject(obj: SnapshotObject, compressionType: String, errors: MutableList<String>) {
        if (!ID_REGEX.matches(obj.objectId)) errors += "invalid objectId=${obj.objectId}"
        if (!isSafeFileName(obj.archiveName)) errors += "invalid archiveName=${obj.archiveName}"
        if (!MD5_REGEX.matches(obj.md5)) errors += "invalid md5=${obj.objectId}"
        if (obj.totalSize <= 0L) errors += "invalid totalSize=${obj.objectId}"
        if (obj.parts.isEmpty()) errors += "empty parts=${obj.objectId}"
        val names = obj.parts.map { it.name }
        if (names.size != names.toSet().size) errors += "duplicate part name=${obj.objectId}"
        if (obj.parts.sumOf { it.size.coerceAtLeast(0L) } != obj.totalSize) errors += "parts total mismatch=${obj.objectId}"
        obj.parts.forEach {
            if (!isSafeFileName(it.name)) errors += "invalid part name=${it.name}"
            if (it.size <= 0L) errors += "invalid part size=${it.name}"
        }
        if (obj.parts.size == 1) {
            if (obj.parts.single().name != obj.archiveName) errors += "single part name mismatch=${obj.objectId}"
        } else if (obj.parts.any { !it.name.startsWith("${obj.archiveName}$PART_INFIX") }) {
            errors += "split part name mismatch=${obj.objectId}"
        }
        val expectedSuffix = when (compressionType) {
            "TAR" -> ".tar"
            "ZSTD" -> ".tar.zst"
            "LZ4" -> ".tar.lz4"
            else -> return
        }
        if (!obj.archiveName.endsWith(expectedSuffix)) errors += "archiveName suffix mismatch=${obj.objectId}"
    }

    private fun isSafeFileName(name: String): Boolean =
        name.isNotEmpty() && name != "." && name != ".." && !name.contains('/') && !name.contains('\\') && !name.contains('\u0000')

    private fun SnapshotEntry.hasIdentity(): Boolean = dev >= 0L && inode >= 0L
    private fun SnapshotEntry.identityKey(): String = "$dev|$inode|${type.name}"

    private fun JsonObject.toSnapshotEntry(): SnapshotEntry? {
        val type = reqString("type").let { runCatching { EntryType.valueOf(it) }.getOrNull() } ?: return null
        return SnapshotEntry(
            path = reqString("path"),
            type = type,
            size = reqLong("size"),
            mtime = reqLong("mtime"),
            mode = reqInt("mode"),
            uid = reqInt("uid"),
            gid = reqInt("gid"),
            symlinkTarget = optString("symlinkTarget"),
            contentSha256 = optString("contentSha256"),
            dev = optLong("dev") ?: -1L,
            inode = optLong("inode") ?: -1L,
            mtimeNanos = optLong("mtimeNanos") ?: -1L,
        )
    }

    private fun JsonObject.toSnapshotObject(): SnapshotObject? {
        val parts = reqArray("parts").mapNotNull { element ->
            element.asObjectOrNull()?.let { part ->
                ObjectPart(name = part.reqString("name"), size = part.reqLong("size"))
            }
        } ?: return null
        if (parts.size != reqArray("parts").size()) return null
        return SnapshotObject(
            objectId = reqString("objectId"),
            archiveName = reqString("archiveName"),
            md5 = reqString("md5"),
            totalSize = reqLong("totalSize"),
            parts = parts,
        )
    }

    private fun JsonObject.toDeltaStep(): DeltaStep? {
        val moves = optArray("moves")?.mapNotNull { it.asObjectOrNull()?.let { m -> SnapshotMove(m.reqString("from"), m.reqString("to")) } } ?: emptyList()
        if ((optArray("moves")?.size() ?: 0) != moves.size) return null
        return DeltaStep(
            sequence = reqInt("sequence"),
            `object` = optObject("object")?.toSnapshotObject(),
            tombstones = optStringList("tombstones"),
            moves = moves,
        )
    }

    private fun JsonElement.asObjectOrNull(): JsonObject? = if (isJsonObject) asJsonObject else null
    private fun JsonElement.asStringOrNull(): String? = if (isJsonPrimitive && asJsonPrimitive.isString) asString else null

    private fun JsonObject.reqString(name: String): String = get(name)?.asStringOrNull() ?: error("missing string $name")
    private fun JsonObject.optString(name: String): String? {
        val value = get(name) ?: return null
        if (value.isJsonNull) return null
        return value.asStringOrNull() ?: error("invalid string $name")
    }
    private fun JsonObject.reqLong(name: String): Long = get(name)?.asLongOrNull() ?: error("missing long $name")
    private fun JsonObject.optLong(name: String): Long? {
        val value = get(name) ?: return null
        if (value.isJsonNull) return null
        return value.asLongOrNull() ?: error("invalid long $name")
    }
    private fun JsonObject.reqInt(name: String): Int = reqLong(name).let { if (it in Int.MIN_VALUE..Int.MAX_VALUE) it.toInt() else error("int overflow $name") }
    private fun JsonObject.reqObject(name: String): JsonObject = get(name)?.asObjectOrNull() ?: error("missing object $name")
    private fun JsonObject.optObject(name: String): JsonObject? {
        val value = get(name) ?: return null
        if (value.isJsonNull) return null
        return value.asObjectOrNull() ?: error("invalid object $name")
    }
    private fun JsonObject.reqArray(name: String): JsonArray = get(name)?.takeIf { it.isJsonArray }?.asJsonArray ?: error("missing array $name")
    private fun JsonObject.optArray(name: String): JsonArray? {
        val value = get(name) ?: return null
        if (value.isJsonNull) return null
        return value.takeIf { it.isJsonArray }?.asJsonArray ?: error("invalid array $name")
    }
    private fun JsonObject.optStringList(name: String): List<String> {
        val array = optArray(name) ?: return emptyList()
        return array.map { it.asStringOrNull() ?: error("invalid string list $name") }
    }
    private fun JsonElement.asLongOrNull(): Long? = if (isJsonPrimitive && asJsonPrimitive.isNumber) asString.toLongOrNull() else null
}
