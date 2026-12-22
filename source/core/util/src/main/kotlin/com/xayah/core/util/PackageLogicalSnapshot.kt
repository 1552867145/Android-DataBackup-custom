package com.xayah.core.util

import com.google.gson.GsonBuilder
import com.google.gson.JsonArray
import com.google.gson.JsonElement
import com.google.gson.JsonNull
import com.google.gson.JsonObject
import com.google.gson.JsonPrimitive
import com.google.gson.JsonParser
import com.google.gson.stream.JsonReader
import com.google.gson.stream.JsonToken
import java.io.Reader
import java.io.OutputStream
import java.io.OutputStreamWriter
import java.io.StringWriter
import java.io.Writer
import java.math.BigDecimal
import java.security.MessageDigest
import com.xayah.core.util.FileSnapshotChainUtil as Chain

/** A standalone file tree whose bytes remain in immutable, existing package objects. */
object PackageLogicalSnapshot {
    const val SCHEMA_VERSION = 2
    const val MEMBERS_DIR = "members"
    const val REPRESENTATIONS_DIR = "representations"
    private val id = Regex("^(?!\\.{1,2}$)[A-Za-z0-9._-]{1,128}$")
    private val sha = Regex("[a-f0-9]{64}")
    private val gson = GsonBuilder().disableHtmlEscaping().create()

    data class FileSource(val path: String, val objectId: String, val memberIndex: Int)
    data class MemberCatalog(
        val schemaVersion: Int = 1,
        val objectId: String,
        val members: List<SnapshotTar.Member>,
    )
    data class CatalogRef(val objectId: String, val path: String, val size: Long, val sha256: String)
    data class Manifest(
        val schemaVersion: Int = SCHEMA_VERSION,
        val snapshotId: String,
        val representationId: String,
        val dataType: String,
        val createdAt: Long,
        val archivePrefix: String,
        val compressionType: String,
        val exclusionList: List<String> = emptyList(),
        val entries: List<Chain.SnapshotEntry> = emptyList(),
        val objects: List<Chain.SnapshotObject> = emptyList(),
        val catalogs: List<CatalogRef> = emptyList(),
        val sources: List<FileSource> = emptyList(),
        /** Audit only: these old snapshots are not required to read this representation. */
        val flattenedFrom: List<String> = emptyList(),
    )
    data class Build(val manifest: Manifest, val memberCatalogs: Map<String, MemberCatalog>)
    data class ObjectReplay(val `object`: Chain.SnapshotObject, val members: List<SnapshotTar.Member>)

    /** Only manifests are loaded; no archive content is read or rewritten. */
    fun flatten(latest: Chain.SnapshotManifest, representationId: String, load: (String) -> Chain.SnapshotManifest?): Build {
        require(id.matches(representationId)) { "Invalid representation id" }
        validateV1(latest)
        val finalFiles = latest.entries.filter { it.type == Chain.EntryType.FILE }.associateBy { it.path }
        val pending = finalFiles.keys.associateWith { it }.toMutableMap() // historical path -> final path
        val sources = mutableListOf<FileSource>()
        val catalogs = linkedMapOf<String, MemberCatalog>()
        val selected = linkedMapOf<String, Chain.SnapshotObject>()
        val definitions = mutableMapOf<String, Chain.SnapshotObject>()
        val visited = linkedSetOf<String>()
        var current = latest
        fun record(obj: Chain.SnapshotObject, files: List<Chain.SnapshotEntry>) {
            val catalog = MemberCatalog(objectId = obj.objectId, members = files.map(::member))
            validateCatalog(catalog)
            var used = false
            files.forEachIndexed { index, entry ->
                val destination = pending.remove(entry.path) ?: return@forEachIndexed
                val final = finalFiles.getValue(destination)
                require(sameContent(entry, final)) { "Source content mismatch: $destination" }
                sources += FileSource(destination, obj.objectId, index)
                used = true
            }
            if (used) {
                require(selected.put(obj.objectId, obj) == null) { "Repeated payload object: ${obj.objectId}" }
                catalogs[obj.objectId] = catalog
            }
        }
        while (true) {
            require(visited.add(current.snapshotId)) { "Snapshot cycle: ${current.snapshotId}" }
            validateV1(current)
            (listOf(current.base) + current.deltaSteps.mapNotNull { it.`object` }).forEach { obj ->
                val old = definitions.putIfAbsent(obj.objectId, obj)
                require(old == null || old == obj) { "Conflicting object definition: ${obj.objectId}" }
            }
            val parentId = current.parentSnapshotId
            if (parentId == null) {
                require(current.deltaSteps.isEmpty()) { "Missing parent for incremental chain" }
                record(current.base, current.entries.filter { it.type == Chain.EntryType.FILE }.sortedBy { it.path })
                require(pending.isEmpty()) { "Missing base payload for ${pending.keys.first()}" }
                break
            }
            require(parentId !in visited) { "Snapshot cycle: $parentId" }
            val parent = load(parentId) ?: error("Missing parent snapshot: $parentId")
            validateV1(parent)
            require(parent.snapshotId == parentId && parent.dataType == current.dataType &&
                parent.archivePrefix == current.archivePrefix && parent.compressionType == current.compressionType &&
                parent.exclusionList == current.exclusionList && parent.base == current.base &&
                current.deltaSteps.isNotEmpty() && parent.deltaSteps == current.deltaSteps.dropLast(1)) {
                "Inconsistent parent chain: $parentId"
            }
            current.ancestorIds?.let { require(it == parent.ancestorIds?.plus(parent.snapshotId) ||
                parent.ancestorIds == null && it.lastOrNull() == parent.snapshotId) { "Ancestor prefix mismatch" } }
            val delta = current.deltaSteps.last()
            val plan = transition(parent.entries, current.entries)
            require(delta.moves.sortedWith(compareBy({ it.from }, { it.to })) == plan.moves &&
                delta.tombstones.sorted() == plan.tombstones) { "Recorded path operations mismatch: ${current.snapshotId}" }
            require((delta.`object` != null) == plan.files.isNotEmpty()) { "Incremental payload presence mismatch" }
            delta.`object`?.let { record(it, plan.files) }
            val reverseMoves = plan.moves.associate { it.to to it.from }
            val oldFiles = parent.entries.filter { it.type == Chain.EntryType.FILE }.associateBy { it.path }
            val currentFiles = current.entries.filter { it.type == Chain.EntryType.FILE }.associateBy { it.path }
            val rewound = mutableMapOf<String, String>()
            pending.forEach { (path, destination) ->
                val oldPath = reverseMoves[path] ?: path
                val old = oldFiles[oldPath] ?: error("Missing historical file source: $path")
                require(sameContent(old, currentFiles.getValue(path))) { "Unrecorded payload change: $path" }
                require(rewound.put(oldPath, destination) == null) { "Ambiguous historical source: $oldPath" }
            }
            pending.clear()
            pending.putAll(rewound)
            current = parent
        }
        val manifest = Manifest(
            snapshotId = latest.snapshotId, representationId = representationId, dataType = latest.dataType,
            createdAt = latest.createdAt, archivePrefix = latest.archivePrefix, compressionType = latest.compressionType,
            exclusionList = latest.exclusionList, entries = latest.entries, objects = selected.values.toList(),
            catalogs = catalogs.values.map(::catalogRef), sources = sources, flattenedFrom = visited.toList(),
        ).canonical()
        latest.ancestorIds?.let { require(it == visited.toList().drop(1).reversed()) { "Ancestor lineage mismatch" } }
        validate(manifest)
        replayPlan(manifest) { catalogs[it.objectId] }
        return Build(manifest, catalogs.toSortedMap())
    }

    /** Advance a v2 tree without reconstructing or downloading its historical object contents. */
    fun advance(
        previous: Manifest, entries: List<Chain.SnapshotEntry>, snapshotId: String, representationId: String,
        createdAt: Long, uploadedObject: Chain.SnapshotObject?, newCatalog: MemberCatalog?,
    ): Build {
        validate(previous)
        validateTree(entries)
        val plan = transition(previous.entries, entries)
        require((uploadedObject != null) == plan.files.isNotEmpty() && (newCatalog != null) == plan.files.isNotEmpty()) {
            "New payload/catalog presence mismatch"
        }
        if (uploadedObject != null) {
            validateObject(uploadedObject, previous.compressionType)
            require(previous.objects.none { it.objectId == uploadedObject.objectId }) { "Immutable object id reused" }
            validateCatalog(requireNotNull(newCatalog) { "Missing new payload catalog: snapshotId=$snapshotId objectId=${uploadedObject.objectId} fileCount=${plan.files.size}" })
            require(newCatalog.objectId == uploadedObject.objectId && newCatalog.members == plan.files.map(::member)) {
                "New payload member set mismatch"
            }
        }
        val oldSources = previous.sources.associateBy { it.path }
        val oldEntries = previous.entries.associateBy { it.path }
        val moves = plan.moves.associate { it.to to it.from }
        val packed = plan.files.mapIndexed { index, entry -> entry.path to index }.toMap()
        val sources = entries.filter { it.type == Chain.EntryType.FILE }.map { entry ->
            packed[entry.path]?.let { return@map FileSource(entry.path,
                requireNotNull(uploadedObject) { "Missing new FILE payload: path=${entry.path} snapshotId=$snapshotId memberIndex=$it" }.objectId, it) }
            val oldPath = moves[entry.path] ?: entry.path
            require(sameContent(requireNotNull(oldEntries[oldPath]) { "Missing prior file: $oldPath" }, entry)) {
                "Unrecorded new content: ${entry.path}"
            }
            requireNotNull(oldSources[oldPath]) { "Missing prior source: $oldPath" }.copy(path = entry.path)
        }
        val used = sources.map { it.objectId }.toSet()
        val allObjects = previous.objects + listOfNotNull(uploadedObject)
        val refs = previous.catalogs + listOfNotNull(newCatalog?.let(::catalogRef))
        val manifest = previous.copy(
            snapshotId = snapshotId, representationId = representationId, createdAt = createdAt, entries = entries,
            sources = sources, objects = allObjects.filter { it.objectId in used }, catalogs = refs.filter { it.objectId in used },
            flattenedFrom = (previous.flattenedFrom + previous.snapshotId).distinct(),
        ).canonical()
        validate(manifest)
        return Build(manifest, if (newCatalog == null) emptyMap() else mapOf(newCatalog.objectId to newCatalog))
    }

    fun replayPlan(manifest: Manifest, loadCatalog: (CatalogRef) -> MemberCatalog?): List<ObjectReplay> {
        validate(manifest)
        val final = manifest.entries.filter { it.type == Chain.EntryType.FILE }.associateBy { it.path }
        val refs = manifest.catalogs.associateBy { it.objectId }
        val sources = manifest.sources.groupBy { it.objectId }
        return manifest.objects.sortedBy { it.objectId }.map { obj ->
            val ref = refs.getValue(obj.objectId)
            val catalog = loadCatalog(ref) ?: error("Missing member catalog: ${ref.path}")
            validateCatalog(catalog)
            require(catalog.objectId == obj.objectId && catalogRef(catalog) == ref) { "Catalog size/hash/reference mismatch: ${ref.path}" }
            val destinations = sources.getValue(obj.objectId).associate { source ->
                require(source.memberIndex in catalog.members.indices) { "Member index out of range: ${source.path}" }
                val member = catalog.members[source.memberIndex]
                val entry = final.getValue(source.path)
                require(member.size == entry.size && member.sha256 == entry.contentSha256) { "Member content mismatch: ${source.path}" }
                source.memberIndex to source.path
            }
            ObjectReplay(obj, catalog.members.mapIndexed { index, member -> member.copy(destination = destinations[index]) })
        }
    }

    fun catalogRef(catalog: MemberCatalog): CatalogRef {
        val bytes = serializeCatalog(catalog).toByteArray(Charsets.UTF_8)
        val hash = digest(bytes)
        return CatalogRef(catalog.objectId, "$MEMBERS_DIR/${catalog.objectId}-$hash.json", bytes.size.toLong(), hash)
    }
    fun representationRelativePath(representationId: String): String {
        require(id.matches(representationId)) { "Invalid representation id" }
        return "$REPRESENTATIONS_DIR/$representationId.json"
    }
    fun serializeManifest(manifest: Manifest): String = StringWriter().also { writeManifest(manifest, it) }.toString()
    /** Stream JSON directly to a Writer without allocating a full manifest String. */
    fun writeManifest(manifest: Manifest, writer: Writer) {
        validate(manifest)
        val json = gson.newJsonWriter(writer)
        gson.toJson(manifest.canonical(), Manifest::class.java, json)
        json.flush()
    }

    /**
     * O(1) 内存流式重写 v2 logical representation 清单中的指定 [Chain.SnapshotObject]，
     * 仅替换 `objects` 数组中 `objectId` 匹配项，其余字段（含海量 `entries`/`sources`）逐 token 透传。
     */
    fun rewriteManifestObjectStreaming(
        reader: Reader,
        writer: Writer,
        updated: Chain.SnapshotObject,
    ): Boolean {
        val input = JsonReader(reader).apply { isLenient = false }
        val output = gson.newJsonWriter(writer)
        var replaced = false
        input.beginObject()
        output.beginObject()
        while (input.hasNext()) {
            val fieldName = input.nextName()
            output.name(fieldName)
            if (fieldName == "objects") {
                input.beginArray()
                output.beginArray()
                while (input.hasNext()) {
                    val elem = JsonParser.parseReader(input).asJsonObject
                    val existing = obj(elem)
                    if (existing.objectId == updated.objectId) {
                        gson.toJson(updated, Chain.SnapshotObject::class.java, output)
                        replaced = true
                    } else {
                        gson.toJson(existing, Chain.SnapshotObject::class.java, output)
                    }
                }
                input.endArray()
                output.endArray()
            } else {
                Chain.copyJsonValue(input, output)
            }
        }
        input.endObject()
        output.endObject()
        if (input.peek() != JsonToken.END_DOCUMENT) {
            throw IllegalArgumentException("Trailing JSON token in logical manifest")
        }
        output.flush()
        return replaced
    }
    /** Count UTF-8 bytes without allocating another full JSON string/byte array for a layout check. */
    fun serializedManifestSize(manifest: Manifest): Long {
        val counter = object : OutputStream() {
            var count = 0L
            override fun write(value: Int) { count = Math.addExact(count, 1L) }
            override fun write(bytes: ByteArray, offset: Int, length: Int) { count = Math.addExact(count, length.toLong()) }
        }
        OutputStreamWriter(counter, Charsets.UTF_8).use { writeManifest(manifest, it) }
        return counter.count
    }
    fun serializeCatalog(catalog: MemberCatalog): String { validateCatalog(catalog); return gson.toJson(catalog) }
    fun parseManifest(text: String?): Manifest? = text?.reader()?.use(::readManifest)
    fun parseCatalog(text: String?): MemberCatalog? = text?.reader()?.use(::readCatalog)
    fun readManifest(reader: Reader): Manifest? = runCatching {
        val input = JsonReader(reader).apply { isLenient = false }
        val entries = mutableListOf<Chain.SnapshotEntry>()
        val sources = mutableListOf<FileSource>()
        val root = header(input, manifestFields) { key ->
            when (key) {
                "entries" -> { array(input) { entries += entry(value(input).asJsonObject) }; true }
                "sources" -> { array(input) { sources += source(value(input).asJsonObject) }; true }
                else -> false
            }
        }
        require(input.peek() == JsonToken.END_DOCUMENT) { "Trailing manifest data" }
        val manifest = Manifest(
            schemaVersion = integer(root, "schemaVersion"), snapshotId = string(root, "snapshotId"),
            representationId = string(root, "representationId"), dataType = string(root, "dataType"),
            createdAt = long(root, "createdAt"), archivePrefix = string(root, "archivePrefix"),
            compressionType = string(root, "compressionType"), exclusionList = strings(root, "exclusionList"),
            entries = entries, sources = sources, objects = list(root, "objects").map { obj(it.asJsonObject) },
            catalogs = list(root, "catalogs").map { ref(it.asJsonObject) }, flattenedFrom = strings(root, "flattenedFrom"),
        )
        validate(manifest)
        manifest.canonical()
    }.getOrNull()
    fun readCatalog(reader: Reader): MemberCatalog? = runCatching {
        val input = JsonReader(reader).apply { isLenient = false }
        val members = mutableListOf<SnapshotTar.Member>()
        val root = header(input, setOf("schemaVersion", "objectId", "members")) { key ->
            if (key != "members") false else { array(input) { members += tarMember(value(input).asJsonObject) }; true }
        }
        require(input.peek() == JsonToken.END_DOCUMENT) { "Trailing catalog data" }
        MemberCatalog(integer(root, "schemaVersion"), string(root, "objectId"), members).also(::validateCatalog)
    }.getOrNull()

    fun validate(manifest: Manifest) {
        require(manifest.schemaVersion == SCHEMA_VERSION && id.matches(manifest.snapshotId) && id.matches(manifest.representationId)) {
            "Invalid logical snapshot version/id"
        }
        require(manifest.createdAt > 0 && manifest.dataType.matches(Regex("[a-z0-9_]{1,64}")) &&
            Chain.isSafeRelativePath(manifest.archivePrefix) && manifest.compressionType in setOf("TAR", "ZSTD", "LZ4")) {
            "Invalid logical snapshot header"
        }
        require(manifest.exclusionList.none { '\u0000' in it } && manifest.flattenedFrom.all { id.matches(it) } &&
            manifest.flattenedFrom.distinct().size == manifest.flattenedFrom.size) { "Invalid exclusions/audit ids" }
        validateTree(manifest.entries)
        require(manifest.objects.map { it.objectId }.distinct().size == manifest.objects.size) { "Duplicate object definitions" }
        manifest.objects.forEach { validateObject(it, manifest.compressionType) }
        val objectIds = manifest.objects.map { it.objectId }.toSet()
        require(manifest.catalogs.map { it.objectId }.toSet() == objectIds && manifest.catalogs.size == objectIds.size) { "Incomplete/duplicate catalogs" }
        manifest.catalogs.forEach { ref ->
            require(id.matches(ref.objectId) && sha.matches(ref.sha256) && ref.size > 0 &&
                ref.path == "$MEMBERS_DIR/${ref.objectId}-${ref.sha256}.json") { "Invalid catalog reference: ${ref.path}" }
        }
        val files = manifest.entries.filter { it.type == Chain.EntryType.FILE }.map { it.path }.toSet()
        require(manifest.sources.map { it.path }.toSet() == files && manifest.sources.size == files.size) { "Incomplete/duplicate FILE sources" }
        require(manifest.sources.map { it.objectId }.toSet() == objectIds) { "Unselected/missing object" }
        require(manifest.sources.map { it.objectId to it.memberIndex }.distinct().size == manifest.sources.size) { "Ambiguous member destinations" }
        manifest.sources.forEach { require(it.objectId in objectIds && it.memberIndex >= 0) { "Invalid FILE source: ${it.path}" } }
    }

    private inline fun <T> List<T>.sortedByStringIfNeeded(crossinline selector: (T) -> String): List<T> {
        for (index in 1 until size) {
            if (selector(this[index - 1]) > selector(this[index])) return sortedBy(selector)
        }
        return this
    }

    private fun Manifest.canonical() = copy(
        entries = Chain.sortedEntriesByPath(entries),
        objects = objects.sortedByStringIfNeeded { it.objectId },
        catalogs = catalogs.sortedByStringIfNeeded { it.objectId },
        sources = sources.sortedByStringIfNeeded { it.path },
    )
    private data class Transition(val files: List<Chain.SnapshotEntry>, val moves: List<Chain.SnapshotMove>, val tombstones: List<String>)
    private fun transition(old: List<Chain.SnapshotEntry>, now: List<Chain.SnapshotEntry>): Transition {
        val diff = Chain.diff(old, now)
        val previous = old.associateBy { it.path }
        return Transition(diff.packedEntries.filter { it.type == Chain.EntryType.FILE },
            diff.moves.filter { previous.getValue(it.from).type == Chain.EntryType.FILE },
            (diff.tombstones + diff.moves.filter { previous.getValue(it.from).type != Chain.EntryType.FILE }.map { it.from }).distinct().sorted())
    }
    private fun sameContent(a: Chain.SnapshotEntry, b: Chain.SnapshotEntry) =
        a.type == Chain.EntryType.FILE && b.type == Chain.EntryType.FILE && a.size == b.size && a.contentSha256 == b.contentSha256
    private fun member(entry: Chain.SnapshotEntry) = SnapshotTar.Member(entry.path, entry.size,
        requireNotNull(entry.contentSha256) { "Missing FILE SHA256 for member: path=${entry.path} actual=${entry.contentSha256} size=${entry.size}" }, null)
    private fun validateV1(manifest: Chain.SnapshotManifest) {
        val result = Chain.validateManifest(manifest)
        require(result.ok) { result.errors.joinToString("; ") }
        validateTree(manifest.entries)
        require(manifest.parentSnapshotId != null || manifest.deltaSteps.isEmpty()) { "Parentless incremental chain" }
    }
    private fun validateTree(entries: List<Chain.SnapshotEntry>) {
        PackageSnapshotTreeValidation.validate(entries)
    }
    private fun validateObject(obj: Chain.SnapshotObject, compression: String) {
        fun safe(name: String) = Chain.isSafeRelativePath(name) && '/' !in name
        require(id.matches(obj.objectId) && safe(obj.archiveName) && obj.md5.matches(Regex("[a-fA-F0-9]{32}")) && obj.totalSize > 0) { "Invalid object: ${obj.objectId}" }
        require(obj.parts.isNotEmpty() && obj.parts.map { it.name }.distinct().size == obj.parts.size &&
            obj.parts.all { safe(it.name) && it.size > 0 }) { "Invalid object parts: ${obj.objectId}" }
        require(obj.parts.fold(0L) { sum, part -> Math.addExact(sum, part.size) } == obj.totalSize) { "Object parts total mismatch" }
        require(if (obj.parts.size == 1) obj.parts.single().name == obj.archiveName else
            obj.parts.all { it.name.startsWith("${obj.archiveName}${Chain.PART_INFIX}") }) { "Object part names mismatch" }
        val suffix = when (compression) { "TAR" -> ".tar"; "ZSTD" -> ".tar.zst"; "LZ4" -> ".tar.lz4"; else -> error("Unsupported compression") }
        require(obj.archiveName.endsWith(suffix)) { "Object compression mismatch" }
    }
    private fun validateCatalog(catalog: MemberCatalog) {
        require(catalog.schemaVersion == 1 && id.matches(catalog.objectId)) { "Invalid catalog version/id" }
        require(catalog.members.map { it.path }.distinct().size == catalog.members.size) { "Duplicate catalog member" }
        catalog.members.forEach { require(Chain.isSafeRelativePath(it.path) && it.size >= 0 && sha.matches(it.sha256) && it.destination == null) { "Invalid catalog member: ${it.path}" } }
    }
    private fun digest(bytes: ByteArray) = MessageDigest.getInstance("SHA-256").digest(bytes).joinToString("") { "%02x".format(it.toInt() and 255) }

    private val manifestFields = setOf("schemaVersion", "snapshotId", "representationId", "dataType", "createdAt", "archivePrefix",
        "compressionType", "exclusionList", "entries", "objects", "catalogs", "sources", "flattenedFrom")
    private fun header(input: JsonReader, allowed: Set<String>, streamed: (String) -> Boolean): JsonObject {
        val root = JsonObject()
        val seen = hashSetOf<String>()
        input.beginObject()
        while (input.hasNext()) {
            val key = input.nextName()
            require(key in allowed && seen.add(key)) { "Unknown/duplicate field: $key" }
            if (!streamed(key)) root.add(key, value(input))
        }
        input.endObject()
        require(seen == allowed) { "Missing fields: ${allowed - seen}" }
        return root
    }
    private fun array(input: JsonReader, item: () -> Unit) {
        input.beginArray()
        var count = 0
        while (input.hasNext()) { require(++count <= 2_000_000) { "Too many metadata items" }; item() }
        input.endArray()
    }
    private fun value(input: JsonReader, depth: Int = 0): JsonElement {
        require(depth <= 32) { "Metadata nesting too deep" }
        return when (input.peek()) {
            JsonToken.BEGIN_OBJECT -> JsonObject().also { result ->
                input.beginObject()
                while (input.hasNext()) {
                    val key = input.nextName()
                    require(!result.has(key)) { "Duplicate field: $key" }
                    result.add(key, value(input, depth + 1))
                }
                input.endObject()
            }
            JsonToken.BEGIN_ARRAY -> JsonArray().also { result -> array(input) { result.add(value(input, depth + 1)) } }
            JsonToken.STRING -> JsonPrimitive(input.nextString())
            JsonToken.NUMBER -> JsonPrimitive(RawNumber(input.nextString()))
            JsonToken.BOOLEAN -> JsonPrimitive(input.nextBoolean())
            JsonToken.NULL -> { input.nextNull(); JsonNull.INSTANCE }
            else -> error("Unexpected metadata token: ${input.peek()}")
        }
    }
    private class RawNumber(private val token: String) : Number() {
        override fun toByte() = BigDecimal(token).toByte()
        override fun toShort() = BigDecimal(token).toShort()
        override fun toInt() = BigDecimal(token).toInt()
        override fun toLong() = BigDecimal(token).toLong()
        override fun toFloat() = token.toFloat()
        override fun toDouble() = token.toDouble()
        override fun toString() = token
    }
    private fun fields(root: JsonObject, required: Set<String>, optional: Set<String> = emptySet()) {
        require(root.keySet().containsAll(required) && root.keySet().all { it in required || it in optional }) { "Unknown/missing object fields" }
    }
    private fun string(root: JsonObject, key: String) = requireNotNull(optionalString(root, key)) { "Missing string: $key" }
    private fun optionalString(root: JsonObject, key: String): String? {
        val value = root[key] ?: return null
        if (value.isJsonNull) return null
        require(value.isJsonPrimitive && value.asJsonPrimitive.isString) { "Invalid string: $key" }
        return value.asString
    }
    private fun long(root: JsonObject, key: String): Long {
        val value = root[key]
        require(value != null && value.isJsonPrimitive && value.asJsonPrimitive.isNumber && value.asString.matches(Regex("-?(0|[1-9][0-9]*)"))) { "Invalid integer: $key" }
        return value.asString.toLongOrNull() ?: error("Integer overflow: $key")
    }
    private fun integer(root: JsonObject, key: String) = long(root, key).let { require(it in Int.MIN_VALUE..Int.MAX_VALUE) { "Integer overflow: $key" }; it.toInt() }
    private fun list(root: JsonObject, key: String): JsonArray { val value = root[key]; require(value != null && value.isJsonArray) { "Missing array: $key" }; return value.asJsonArray }
    private fun strings(root: JsonObject, key: String) = list(root, key).map { require(it.isJsonPrimitive && it.asJsonPrimitive.isString) { "Invalid string array: $key" }; it.asString }
    private fun entry(root: JsonObject): Chain.SnapshotEntry {
        fields(root, setOf("path", "type", "size", "mtime", "mode", "uid", "gid", "dev", "inode", "mtimeNanos"), setOf("symlinkTarget", "contentSha256"))
        return Chain.SnapshotEntry(string(root, "path"), Chain.EntryType.valueOf(string(root, "type")), long(root, "size"), long(root, "mtime"),
            integer(root, "mode"), integer(root, "uid"), integer(root, "gid"), optionalString(root, "symlinkTarget"), optionalString(root, "contentSha256"),
            long(root, "dev"), long(root, "inode"), long(root, "mtimeNanos"))
    }
    private fun source(root: JsonObject): FileSource { fields(root, setOf("path", "objectId", "memberIndex")); return FileSource(string(root, "path"), string(root, "objectId"), integer(root, "memberIndex")) }
    private fun ref(root: JsonObject): CatalogRef { fields(root, setOf("objectId", "path", "size", "sha256")); return CatalogRef(string(root, "objectId"), string(root, "path"), long(root, "size"), string(root, "sha256")) }
    private fun obj(root: JsonObject): Chain.SnapshotObject {
        fields(root, setOf("objectId", "archiveName", "md5", "totalSize", "parts"))
        val parts = list(root, "parts").map { val part = it.asJsonObject; fields(part, setOf("name", "size")); Chain.ObjectPart(string(part, "name"), long(part, "size")) }
        return Chain.SnapshotObject(string(root, "objectId"), string(root, "archiveName"), string(root, "md5"), long(root, "totalSize"), parts)
    }
    private fun tarMember(root: JsonObject): SnapshotTar.Member {
        fields(root, setOf("path", "size", "sha256"), setOf("destination"))
        return SnapshotTar.Member(string(root, "path"), long(root, "size"), string(root, "sha256"), optionalString(root, "destination"))
    }
}
