package com.xayah.core.util

import com.google.gson.JsonArray
import com.google.gson.JsonElement
import com.google.gson.JsonNull
import com.google.gson.JsonObject
import com.google.gson.JsonPrimitive
import com.google.gson.stream.JsonReader
import com.google.gson.stream.JsonToken
import java.io.IOException
import java.io.Reader
import java.math.BigDecimal

/** Stream entries once, retaining paths for duplicate/tree checks rather than an entire JSON/entry tree. */
internal object PackageMaintenanceManifestReader {
    data class Summary(
        val manifest: FileSnapshotChainUtil.SnapshotManifest,
        val entryCount: Long,
        val fileCount: Long,
        val fileBytes: Long,
        val memberMetadataBytes: Long,
    )

    private val manifestFields = setOf("schemaVersion", "snapshotId", "dataType", "createdAt", "parentSnapshotId",
        "archivePrefix", "compressionType", "exclusionList", "base", "deltaSteps", "entries", "ancestorIds")
    private val entryFields = setOf("path", "type", "size", "mtime", "mode", "uid", "gid", "symlinkTarget",
        "contentSha256", "dev", "inode", "mtimeNanos")
    private val objectFields = setOf("objectId", "archiveName", "md5", "totalSize", "parts")

    fun read(reader: Reader): Summary {
        val input = JsonReader(reader).apply { isLenient = false }
        val header = JsonObject()
        val fields = HashSet<String>()
        val paths = HashSet<String>()
        val nonDirPaths = HashSet<String>()
        val requiredDirectories = HashSet<String>()
        var count = 0L
        var files = 0L
        var bytes = 0L
        var memberBytes = 0L
        input.beginObject()
        while (input.hasNext()) {
            val key = input.nextName()
            require(key in manifestFields && fields.add(key)) { "Unknown/duplicate manifest field: $key" }
            if (key != "entries") {
                header.add(key, value(input))
                continue
            }
            input.beginArray()
            while (input.hasNext()) {
                val entry = value(input).asJsonObject
                require(entry.keySet().all { it in entryFields }) { "Unknown entry field" }
                val path = string(entry, "path")
                require(FileSnapshotChainUtil.isSafeRelativePath(path) && paths.add(path)) { "Invalid/duplicate entry: $path" }
                require(++count <= 2_000_000L) { "Too many snapshot entries" }
                var parent = path.substringBeforeLast('/', "")
                while (parent.isNotEmpty()) {
                    if (!requiredDirectories.add(parent)) break
                    parent = parent.substringBeforeLast('/', "")
                }
                val size = integer(entry, "size")
                val mtime = integer(entry, "mtime")
                val mode = integer(entry, "mode")
                require(integer(entry, "uid") in Int.MIN_VALUE.toLong()..Int.MAX_VALUE.toLong() &&
                    integer(entry, "gid") in Int.MIN_VALUE.toLong()..Int.MAX_VALUE.toLong()) { "Entry owner overflow: $path" }
                val nanos = optionalInteger(entry, "mtimeNanos") ?: -1L
                require(
                    size >= 0 &&
                        mtime in PackageSnapshotTreeValidation.MIN_MTIME_SECONDS..PackageSnapshotTreeValidation.MAX_MTIME_SECONDS &&
                        mode in 0..4095 &&
                        nanos in -1L..999999999L
                ) { "Invalid entry metadata: $path" }
                optionalInteger(entry, "dev"); optionalInteger(entry, "inode")
                val hash = optionalString(entry, "contentSha256")
                val target = optionalString(entry, "symlinkTarget")
                when (string(entry, "type")) {
                    "FILE" -> {
                        require(hash != null && hash.matches(Regex("[a-f0-9]{64}")) && target.isNullOrEmpty()) { "Invalid FILE: $path" }
                        nonDirPaths.add(path)
                        files++
                        bytes = Math.addExact(bytes, size)
                        // Explicit estimate of a minimal member record, not serialized v2 bytes.
                        memberBytes = Math.addExact(memberBytes, path.toByteArray(Charsets.UTF_8).size + 128L)
                    }
                    "DIR" -> {
                        require(hash == null && target.isNullOrEmpty()) { "Invalid DIR: $path" }
                    }
                    "SYMLINK" -> {
                        require(hash == null && !target.isNullOrEmpty() && '\u0000' !in target) { "Invalid link: $path" }
                        nonDirPaths.add(path)
                        if (!target.startsWith('/')) {
                            var depth = path.count { it == '/' }
                            target.split('/').forEach { part ->
                                when (part) { "", "." -> Unit; ".." -> require(--depth >= 0) { "Link escapes snapshot: $path" }; else -> depth++ }
                            }
                        }
                    }
                    else -> error("Unknown entry type: $path")
                }
            }
            input.endArray()
        }
        input.endObject()
        require("entries" in fields && input.peek() == JsonToken.END_DOCUMENT) { "Incomplete/trailing manifest JSON" }
        require(requiredDirectories.none { it in nonDirPaths }) { "Snapshot entry is below a non-directory ancestor" }
        require(integer(header, "schemaVersion") == 1L && integer(header, "createdAt") > 0L) { "Invalid manifest version/time" }
        validateObjectFields(header.getAsJsonObject("base"))
        header.getAsJsonArray("deltaSteps").forEach { step ->
            val delta = step.asJsonObject
            require(delta.keySet().all { it in setOf("sequence", "object", "tombstones", "moves") }) { "Unknown delta field" }
            integer(delta, "sequence")
            delta["object"]?.takeUnless { it.isJsonNull }?.let { validateObjectFields(it.asJsonObject) }
            delta.getAsJsonArray("moves")?.forEach { move ->
                require(move.asJsonObject.keySet().all { it in setOf("from", "to") }) { "Unknown move field" }
            }
        }
        header.add("entries", JsonArray())
        val manifest = FileSnapshotChainUtil.parseManifest(header.toString()) ?: error("Invalid manifest header/object definition")
        return Summary(manifest, count, files, bytes, memberBytes)
    }

    fun validateObjectFields(obj: JsonObject) {
        require(obj.keySet().all { it in objectFields }) { "Unknown object field" }
        integer(obj, "totalSize")
        obj.getAsJsonArray("parts").forEach { part ->
            require(part.asJsonObject.keySet().all { it in setOf("name", "size") }) { "Unknown part field" }
            integer(part.asJsonObject, "size")
        }
    }

    fun json(reader: Reader): JsonObject {
        val input = JsonReader(reader).apply { isLenient = false }
        val result = value(input)
        require(result.isJsonObject && input.peek() == JsonToken.END_DOCUMENT) { "Incomplete/trailing metadata JSON" }
        return result.asJsonObject
    }

    private fun value(input: JsonReader, depth: Int = 0): JsonElement {
        require(depth <= 32) { "Metadata nesting too deep" }
        return when (input.peek()) {
            JsonToken.BEGIN_OBJECT -> JsonObject().also { result ->
                input.beginObject()
                while (input.hasNext()) {
                    val name = input.nextName()
                    require(!result.has(name)) { "Duplicate JSON field: $name" }
                    result.add(name, value(input, depth + 1))
                }
                input.endObject()
            }
            JsonToken.BEGIN_ARRAY -> JsonArray().also { result ->
                input.beginArray()
                while (input.hasNext()) {
                    require(result.size() < 1_000_000) { "Metadata array too large" }
                    result.add(value(input, depth + 1))
                }
                input.endArray()
            }
            JsonToken.STRING -> JsonPrimitive(input.nextString())
            JsonToken.NUMBER -> JsonPrimitive(RawNumber(input.nextString()))
            JsonToken.BOOLEAN -> JsonPrimitive(input.nextBoolean())
            JsonToken.NULL -> { input.nextNull(); JsonNull.INSTANCE }
            else -> throw IOException("Unexpected JSON token: ${input.peek()}")
        }
    }

    /** Preserve the JSON number token so integer validation cannot normalize 1e0 or 1.0 to 1. */
    private class RawNumber(private val token: String) : Number() {
        override fun toByte() = BigDecimal(token).toByte()
        override fun toShort() = BigDecimal(token).toShort()
        override fun toInt() = BigDecimal(token).toInt()
        override fun toLong() = BigDecimal(token).toLong()
        override fun toFloat() = token.toFloat()
        override fun toDouble() = token.toDouble()
        override fun toString() = token
    }

    fun string(json: JsonObject, key: String): String = optionalString(json, key) ?: error("Missing string: $key")
    fun optionalString(json: JsonObject, key: String): String? {
        val value = json[key] ?: return null
        if (value.isJsonNull) return null
        require(value.isJsonPrimitive && value.asJsonPrimitive.isString) { "Invalid string: $key" }
        return value.asString
    }
    fun integer(json: JsonObject, key: String): Long = optionalInteger(json, key) ?: error("Missing integer: $key")
    fun optionalInteger(json: JsonObject, key: String): Long? {
        val value = json[key] ?: return null
        if (value.isJsonNull) return null
        require(value.isJsonPrimitive && value.asJsonPrimitive.isNumber && value.asString.matches(Regex("-?(0|[1-9][0-9]*)"))) { "Invalid integer: $key" }
        return value.asString.toLongOrNull() ?: error("Integer overflow: $key")
    }
}
