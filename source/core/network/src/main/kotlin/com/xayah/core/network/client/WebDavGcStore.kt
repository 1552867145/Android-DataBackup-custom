package com.xayah.core.network.client

import com.google.gson.stream.JsonReader
import com.google.gson.stream.JsonToken
import com.xayah.core.util.PackageGcStore
import com.xayah.core.util.SnapshotRemoteStore
import okhttp3.Credentials
import okhttp3.HttpUrl
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response
import java.io.IOException
import java.io.InputStream
import java.nio.charset.CodingErrorAction

/** In-place GC in one explicitly marked loopback fixture. No MOVE, COPY or archive transfer API. */
internal class WebDavGcStore(
    private val remote: String,
    private val host: HttpUrl,
    private val http: OkHttpClient,
    user: String,
    password: String,
    private val debuggable: Boolean,
) : PackageGcStore {
    private val scope = WebDavMaintenanceScope(remote)
    private val reader = WebDavMaintenanceReader(remote, host, http, user, password)
    private val authorization = Credentials.basic(user, password)

    override fun listDirectory(path: String, refresh: Boolean): List<SnapshotRemoteStore.RemoteEntry>? = reader.listDirectory(path, refresh)
    override fun openMetadata(path: String): InputStream? = reader.openMetadata(path)

    private fun request(path: String) = Request.Builder().url(host.newBuilder().apply {
        scope.pathSegments(path).forEach(::addPathSegment)
    }.build()).header("Authorization", authorization).header("Accept-Encoding", "identity")

    override fun requireIsolation() {
        require(debuggable && remote == "codex-phase4-isolated" && host.host in setOf("127.0.0.1", "::1") &&
            host.scheme == "http" && host.query == null && host.fragment == null &&
            !http.followRedirects && !http.followSslRedirects) {
            "真实目录GC执行锁定：仅调试版、literal loopback 和第4段独立隔离目录允许维护"
        }
        val text = reader.openMetadata("$remote/.databackup/gc-isolation.json")?.use { decode(it.readLimited(4096)) }
            ?: throw IOException("GC隔离能力标记缺失，零写入、零删除")
        val json = JsonReader(text.reader()).apply { isLenient = false }
        val fields = mutableSetOf<String>()
        json.beginObject()
        while (json.hasNext()) {
            val name = json.nextName()
            require(fields.add(name)) { "GC隔离标记重复字段，零删除" }
            when (name) {
                "schemaVersion" -> require(json.peek() == JsonToken.NUMBER && json.nextString() == "1")
                "fixtureId" -> require(json.peek() == JsonToken.STRING && json.nextString() == remote)
                "metadataWrites", "permanentDeletes", "listingsVerified", "conditionalWritesVerified" ->
                    require(json.peek() == JsonToken.BOOLEAN && json.nextBoolean()) { "后端GC能力未通过实测：$name，仅读预览" }
                else -> error("GC隔离标记未知字段：$name，零删除")
            }
        }
        json.endObject()
        require(fields == setOf("schemaVersion", "fixtureId", "metadataWrites", "permanentDeletes", "listingsVerified", "conditionalWritesVerified") &&
            json.peek() == JsonToken.END_DOCUMENT) { "GC隔离标记缺字段/截断/尾随，零删除" }
    }

    private fun maintenance(path: String, mutable: Boolean) {
        requireIsolation()
        scope.requireMetadata(path)
        val parts = scope.pathSegments(path).drop(1)
        require(parts.size == 6 && parts.take(2) == listOf(".databackup", "packages") && parts[4] == "maintenance") {
            "GC只能写packages维护记录：$path"
        }
        require(if (mutable) parts[5] == "gc-state.json" else
            parts[5].startsWith("gc-") && parts[5].endsWith(".json") && parts[5] != "gc-state.json") {
            "GC状态/不可变计划路径不符：$path"
        }
    }

    override fun writeNewMaintenance(path: String, text: String) {
        maintenance(path, false)
        require(text.toByteArray(Charsets.UTF_8).size <= MAX_METADATA_BYTES) { "GC计划超出元数据资源限制" }
        val parent = path.substringBeforeLast('/')
        http.newCall(request(parent).method("MKCOL", null).build()).execute().use { response ->
            if (response.code !in setOf(201, 405)) throw IOException("GC计划目录 MKCOL $parent HTTP ${response.code}")
        }
        try {
            http.newCall(request(path).header("If-None-Match", "*")
                .put(text.toRequestBody(JSON_TYPE)).build()).execute().use { response ->
                if (response.code !in setOf(200, 201, 204)) throw IOException("GC不可变计划 PUT $path HTTP ${response.code}")
            }
        } catch (failure: IOException) {
            if (!exactRemote(path, text)) throw failure
        }
        require(exactRemote(path, text)) { "GC不可变计划读回不符：$path，零对象删除" }
    }

    override fun replaceState(path: String, expectedText: String?, text: String) {
        maintenance(path, true)
        require(text.toByteArray(Charsets.UTF_8).size <= MAX_METADATA_BYTES) { "GC状态超出元数据资源限制" }
        val before = readState(path)
        // A completed write whose response was lost must not be submitted again.
        if (before?.first == text) return
        require(before?.first == expectedText) { "GC状态已变化，拒绝覆盖：$path" }
        val builder = request(path)
        if (before == null) builder.header("If-None-Match", "*")
        else builder.header("If-Match", before.second ?: throw IOException("GC状态没有强ETag，拒绝条件写入：$path"))
        try {
            http.newCall(builder.put(text.toRequestBody(JSON_TYPE)).build()).execute().use { response ->
                if (response.code !in setOf(200, 201, 204)) throw IOException("GC状态条件 PUT $path HTTP ${response.code}")
            }
        } catch (failure: IOException) {
            if (!exactRemote(path, text)) throw failure
        }
        require(exactRemote(path, text)) { "GC状态读回不符：$path；保留逐项事务记录" }
    }

    /** The coordinator calls this only after persisting an expired, still-unreferenced purge intent. */
    override fun deleteFile(path: String, expectedSize: Long) {
        requireIsolation()
        val parts = scope.pathSegments(path).drop(1)
        require(parts.size == 7 && parts.take(2) == listOf(".databackup", "packages") &&
            parts[2].matches(PACKAGE) && parts[3].matches(USER) && parts[3].toIntOrNull() != null &&
            parts[4] == "objects" && parts[5].matches(OBJECT_ID) && parts[6].matches(ARCHIVE_FILE) && expectedSize >= 0) {
            "GC永久删除仅允许已登记的对象分卷/校验单文件：$path"
        }
        val before = headFile(path)
        if (before == null) return // Lost DELETE response / resumed persisted purge intent, never another DELETE.
        require(before.first == expectedSize) { "GC候选大小与计划不符：$path ${before.first}/$expectedSize，零本项删除" }
        val etag = before.second ?: throw IOException("GC候选缺少强ETag：$path，零本项删除")
        try {
            http.newCall(request(path).header("If-Match", etag).delete().build()).execute().use { response ->
                if (response.code !in setOf(200, 204, 404)) throw IOException("GC条件 DELETE $path HTTP ${response.code}")
            }
        } catch (failure: IOException) {
            if (headFile(path) != null) throw failure
            return
        }
        require(headFile(path) == null) { "GC删除未服务端完成：$path；保持purge intent，不继续其他对象" }
    }

    private fun headFile(path: String): Pair<Long, String?>? {
        http.newCall(request(path).head().build()).execute().use { response ->
            if (response.code == 404) return null
            if (response.code != 200) throw IOException("GC候选 HEAD $path HTTP ${response.code}")
            val size = contentLength(response, required = true)
            return size to strongEtag(response)
        }
    }

    private fun readState(path: String): Pair<String, String?>? {
        http.newCall(request(path).get().build()).execute().use { response ->
            if (response.code == 404) return null
            if (response.code != 200) throw IOException("GC状态复核 GET $path HTTP ${response.code}")
            val expected = contentLength(response, required = false)
            val bytes = response.body?.byteStream()?.readLimited(MAX_METADATA_BYTES) ?: throw IOException("GC状态GET缺正文：$path")
            require(expected < 0 || bytes.size.toLong() == expected) { "GC状态正文截断/大小不符：$path" }
            return decode(bytes) to strongEtag(response)
        }
    }

    private fun exactRemote(path: String, text: String): Boolean = reader.openMetadata(path)?.use {
        decode(it.readLimited(MAX_METADATA_BYTES)) == text
    } ?: false

    private fun strongEtag(response: Response): String? {
        val values = response.headers.values("ETag")
        if (values.size > 1) throw IOException("GC响应含重复ETag")
        return values.singleOrNull()?.takeIf { it.length in 2..512 && it.startsWith('"') && it.endsWith('"') &&
            !it.startsWith("W/") && it.substring(1, it.length - 1).none { c -> c == '"' || c.code < 33 || c.code == 127 } }
    }

    private fun contentLength(response: Response, required: Boolean): Long {
        val lengths = response.headers.values("Content-Length")
        if (lengths.size > 1) throw IOException("GC响应含重复Content-Length")
        val length = lengths.singleOrNull()?.let {
            if (!it.matches(Regex("[0-9]+"))) throw IOException("GC响应Content-Length非法")
            it.toLongOrNull() ?: throw IOException("GC响应Content-Length溢出")
        }
        if (length != null && response.header("Transfer-Encoding") != null) throw IOException("GC响应传输边界不明确")
        if (required && length == null) throw IOException("GC候选HEAD缺少Content-Length")
        return length ?: response.body?.contentLength() ?: -1L
    }

    private fun InputStream.readLimited(limit: Int): ByteArray {
        val out = java.io.ByteArrayOutputStream()
        val buffer = ByteArray(8192)
        while (true) {
            val n = read(buffer)
            if (n < 0) break
            require(out.size().toLong() + n <= limit) { "GC元数据超过读取限制" }
            out.write(buffer, 0, n)
        }
        return out.toByteArray()
    }

    private fun decode(bytes: ByteArray): String = Charsets.UTF_8.newDecoder()
        .onMalformedInput(CodingErrorAction.REPORT).onUnmappableCharacter(CodingErrorAction.REPORT)
        .decode(java.nio.ByteBuffer.wrap(bytes)).toString()

    companion object {
        private val MAX_METADATA_BYTES = com.xayah.core.util.PackageGcCoordinator.MAX_GC_STATE_BYTES.toInt()
        private val JSON_TYPE = "application/json; charset=utf-8".toMediaType()
        private val PACKAGE = Regex("[A-Za-z0-9_]+(?:[.][A-Za-z0-9_]+)*")
        private val USER = Regex("0|[1-9][0-9]*")
        private val OBJECT_ID = Regex("(?!\\.{1,2}$)[A-Za-z0-9._-]{1,128}")
        private val ARCHIVE_FILE = Regex("[^/\\\\\\u0000-\\u001f\\u007f]+[.]tar(?:[.](?:zst|lz4))?(?:[.]part[.][^/\\\\\\u0000-\\u001f\\u007f]+|[.]md5)?")
    }
}
