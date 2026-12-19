package com.xayah.core.network.client

import com.google.gson.stream.JsonReader
import com.google.gson.stream.JsonToken
import com.xayah.core.util.PackageRebaseStore
import com.xayah.core.util.SnapshotRemoteStore
import okhttp3.Credentials
import okhttp3.HttpUrl
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import java.io.IOException
import java.io.InputStream

/** This stage is deliberately limited to a marked literal-loopback fixture; no real-cloud override. */
internal class WebDavRebaseStore(
    private val remote: String,
    private val host: HttpUrl,
    private val http: OkHttpClient,
    user: String,
    password: String,
    private val debuggable: Boolean,
) : PackageRebaseStore {
    private val scope = WebDavMaintenanceScope(remote)
    private val authorization = Credentials.basic(user, password)
    private val reader = WebDavMaintenanceReader(remote, host, http, user, password)
    override fun listDirectory(path: String, refresh: Boolean): List<SnapshotRemoteStore.RemoteEntry>? = reader.listDirectory(path, refresh)
    override fun openMetadata(path: String): InputStream? = reader.openMetadata(path)

    private fun url(path: String): HttpUrl = host.newBuilder().apply { scope.pathSegments(path).forEach(::addPathSegment) }.build()
    private fun request(path: String) = Request.Builder().url(url(path)).header("Authorization", authorization)
        .header("Accept-Encoding", "identity")

    override fun requireIsolation() {
        require(debuggable && remote in setOf("codex-phase3-isolated", "codex-phase4-isolated") && host.host in setOf("127.0.0.1", "::1") &&
            host.scheme == "http" && host.query == null && host.fragment == null && !http.followRedirects && !http.followSslRedirects) {
            "真实目录执行锁定：仅调试版、literal loopback 和独立隔离目录允许维护写入"
        }
        val text = reader.openMetadata("$remote/.databackup/isolation.json")?.use { input ->
            val bytes = input.readBytesLimited(4096)
            bytes.toString(Charsets.UTF_8)
        } ?: throw IOException("隔离标记缺失，零写入")
        val json = JsonReader(text.reader()).apply { isLenient = false }
        val fields = mutableSetOf<String>()
        json.beginObject()
        while (json.hasNext()) {
            val field = json.nextName()
            require(fields.add(field)) { "隔离标记重复字段，零写入" }
            when (field) {
                "schemaVersion" -> require(json.peek() == JsonToken.NUMBER && json.nextString() == "1")
                "fixtureId" -> require(json.peek() == JsonToken.STRING && json.nextString() == remote)
                "metadataWrites" -> require(json.peek() == JsonToken.BOOLEAN && json.nextBoolean())
                else -> error("隔离标记未知字段，零写入")
            }
        }
        json.endObject()
        require(fields == setOf("schemaVersion", "fixtureId", "metadataWrites") && json.peek() == JsonToken.END_DOCUMENT) {
            "隔离标记无效/截断，零写入"
        }
    }

    private fun requireWrite(path: String, head: Boolean) {
        requireIsolation()
        scope.requireMetadata(path)
        val parts = scope.pathSegments(path).drop(1)
        val packageMetadata = parts.size == 6 && parts.take(2) == listOf(".databackup", "packages") &&
            parts[4] in setOf("representations", "members", "maintenance")
        val packageHead = parts.size == 5 && parts.take(2) == listOf(".databackup", "packages") && parts.last() == ".incremental-head.json"
        val versionHead = parts.size == 4 && parts[0] == "apps" && parts.last() == ".incremental-head.json"
        require(if (head) packageHead || versionHead else packageMetadata) { "维护只能写新清单/校验/日志或替换head：$path" }
    }

    override fun writeNewMetadata(path: String, text: String) {
        requireWrite(path, false)
        val segments = scope.pathSegments(path)
        // MKCOL creates only metadata parents, never an archive directory.
        for (n in 1 until segments.size) {
            val directory = segments.take(n).joinToString("/")
            http.newCall(request(directory).method("MKCOL", null).build()).execute().use { response ->
                if (response.code !in setOf(201, 405)) throw IOException("MKCOL $directory HTTP ${response.code}")
            }
        }
        http.newCall(request(path).header("If-None-Match", "*").put(text.toRequestBody("application/octet-stream".toMediaType())).build())
            .execute().use { response ->
                if (response.code !in setOf(200, 201, 204)) throw IOException("不可变元数据 PUT $path HTTP ${response.code}")
            }
    }

    override fun replaceHead(path: String, expectedText: String, text: String) {
        requireWrite(path, true)
        val etag = http.newCall(request(path).get().build()).execute().use { response ->
            if (response.code != 200) throw IOException("head复核 $path HTTP ${response.code}")
            val actual = response.body?.byteStream()?.use { it.readBytesLimited(4 * 1024 * 1024) }?.toString(Charsets.UTF_8)
            require(actual == expectedText) { "head与计划不符，拒绝覆盖：$path" }
            response.header("ETag")?.takeIf { it.startsWith('"') && it.endsWith('"') && !it.startsWith("W/") }
                ?: throw IOException("当前隔离后端未提供强ETag，不能条件提交head")
        }
        http.newCall(request(path).header("If-Match", etag).put(text.toRequestBody("application/json; charset=utf-8".toMediaType())).build())
            .execute().use { response ->
                if (response.code !in setOf(200, 201, 204)) throw IOException("条件head PUT $path HTTP ${response.code}")
            }
    }

    private fun InputStream.readBytesLimited(limit: Int): ByteArray {
        val out = java.io.ByteArrayOutputStream()
        val buffer = ByteArray(8192)
        while (true) { val n = read(buffer); if (n < 0) break; require(out.size().toLong() + n <= limit); out.write(buffer, 0, n) }
        return out.toByteArray()
    }
}
