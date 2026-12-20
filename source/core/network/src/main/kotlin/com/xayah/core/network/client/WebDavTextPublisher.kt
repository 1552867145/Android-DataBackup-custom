package com.xayah.core.network.client

import com.google.gson.GsonBuilder
import com.google.gson.stream.JsonReader
import com.google.gson.stream.JsonToken
import com.xayah.core.util.SnapshotHeadPublicationGuard
import okhttp3.HttpUrl
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.charset.CodingErrorAction
import java.security.MessageDigest
import java.util.UUID

/** Small heads only. Immutable archives never pass through this publisher. */
internal class WebDavTextPublisher(
    private val http: OkHttpClient,
    private val url: (String) -> HttpUrl,
    private val authorization: String,
    private val isValidHead: (String) -> Boolean,
    private val report: (String) -> Unit = {},
) {
    // OpenList returns signed download redirects even for small metadata. OkHttp strips credentials when the host changes.
    private val readHttp = http.newBuilder().followRedirects(true).followSslRedirects(true).build()
    private val writeHttp = http.newBuilder().followRedirects(false).followSslRedirects(false).build()
    private data class Stored(val bytes: ByteArray, val etag: String?) {
        fun equalsText(text: String?): Boolean = text != null && bytes.contentEquals(text.toByteArray(Charsets.UTF_8))
        fun text(): String = Charsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
            .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes)).toString()
    }

    private data class Recovery(
        val schemaVersion: Int = 1,
        val kind: String = KIND,
        val path: String,
        val transactionId: String,
        val oldText: String?,
        val oldSha256: String?,
        val newText: String,
        val newSha256: String,
    )

    companion object {
        private const val KIND = "databackup-head-publication"
        private const val MAX_HEAD_BYTES = 4 * 1024 * 1024
        private const val MAX_RECOVERY_BYTES = 16 * 1024 * 1024
        private val gson = GsonBuilder().disableHtmlEscaping().serializeNulls().create()
        // The application also excludes maintenance/backup concurrency. This lock covers helper instances.
        private val publicationLock = Any()
        private fun sha256(text: String): String = MessageDigest.getInstance("SHA-256")
            .digest(text.toByteArray(Charsets.UTF_8)).joinToString("") { "%02x".format(it.toInt() and 0xff) }
    }

    /** A persisted recovery record is checked on every head read, including after an app restart. */
    fun read(path: String): String? = synchronized(publicationLock) {
        val normalized = normalize(path)
        val recovery = recovery(normalized)
        if (recovery == null) {
            val current = get(normalized) ?: return@synchronized null
            if (!valid(current)) throw IOException("head不可严格解析：$normalized")
            return@synchronized current.text()
        }
        val (record, _) = recovery
        val current = try {
            get(normalized)
        } catch (failure: IOException) {
            pending(record, "正式head读取失败，拒绝静默回退旧根：${failure.message}")
            throw failure
        }
        when {
            matches(current, record.newText) -> record.newText
            matches(current, record.oldText) -> {
                pending(record, "发布尚未完成，保留旧根")
                record.oldText
            }
            valid(current) -> {
                pending(record, "正式head为第三方有效正文，拒绝自动覆盖")
                current!!.text()
            }
            else -> {
                pending(record, "正式head缺失或损坏，使用已保存旧根")
                record.oldText
            }
        }
    }

    /** MOVE is attempted for compatibility; a verified direct PUT is the backend-independent fallback. */
    fun replace(path: String, text: String) = replaceInternal(path, text, enforceExpected = false, expectedOldText = null)

    /**
     * Compare-and-swap head publication.
     * Rejects publication if the current remote head does not strictly match [expectedOldText].
     * When the remote already exists and exposes a strong ETag, prefers conditional PUT with If-Match
     * over unconditional MOVE Overwrite:T so concurrent external edits are never silently overwritten.
     */
    fun replaceIfMatch(path: String, expectedOldText: String?, newText: String) =
        replaceInternal(path, newText, enforceExpected = true, expectedOldText = expectedOldText)

    private fun replaceInternal(
        path: String,
        text: String,
        enforceExpected: Boolean,
        expectedOldText: String?,
    ) = synchronized(publicationLock) {
        val normalized = normalize(path)
        if (!isValidHead(text) || text.toByteArray(Charsets.UTF_8).size > MAX_HEAD_BYTES) {
            throw IOException("无效/过大的head正文：$normalized")
        }
        settlePrevious(normalized, text, enforceExpected, expectedOldText)
        val old = get(normalized)
        if (old != null && !valid(old)) throw IOException("旧head不可解析，禁止覆盖：$normalized")
        if (enforceExpected && !matches(old, expectedOldText)) {
            throw IOException("head已被并发或外部修改（CAS不匹配），拒绝覆盖：$normalized")
        }
        if (matches(old, text)) return@synchronized
        val record = Recovery(path = normalized, transactionId = UUID.randomUUID().toString(),
            oldText = old?.text(), oldSha256 = old?.text()?.let(::sha256), newText = text, newSha256 = sha256(text))
        val serialized = gson.toJson(record)
        val sidecar = SnapshotHeadPublicationGuard.recoveryPath(normalized)
        putNewVerified(sidecar, serialized, MAX_RECOVERY_BYTES)
        report("head发布 planId=${record.transactionId} path=$normalized 已持久保存旧/新根")
        val temp = tempPath(record)
        var failure: IOException? = null
        try {
            val beforeMove = get(normalized)
            if (!matches(beforeMove, record.oldText)) throw IOException("写入前head已改变，拒绝覆盖：$normalized")
            val preferConditionalPut = enforceExpected && beforeMove != null && beforeMove.etag != null
            if (!preferConditionalPut) {
                putNewVerified(temp, text, MAX_HEAD_BYTES)
                val rechecked = get(normalized)
                if (!matches(rechecked, record.oldText)) throw IOException("MOVE前head已改变，拒绝覆盖：$normalized")
                val overwriteHeader = if (record.oldText == null) "F" else "T"
                try {
                    writeHttp.newCall(request(temp).method("MOVE", null).header("Destination", url(normalized).toString())
                        .header("Overwrite", overwriteHeader).build()).execute().use { response ->
                        if (response.code !in setOf(200, 201, 204)) throw httpFailure("MOVE", "$temp -> $normalized", response)
                    }
                } catch (moveFailure: IOException) {
                    failure = moveFailure
                    report("head发布 planId=${record.transactionId} MOVE失败，复核后尝试PUT：${moveFailure.message}")
                }
                val afterMove = get(normalized)
                if (matches(afterMove, text)) {
                    confirmed(record, serialized, "MOVE/响应复核")
                    return@synchronized
                }
                if (!matches(afterMove, record.oldText)) throw IOException("MOVE后head既非旧正文也非新正文，禁止盲目PUT：$normalized", failure)
            }
            // Strong ETags protect a capable backend. Others use the immediately checked old body under the same-phone gate.
            var actual = get(normalized)
            if (!matches(actual, record.oldText)) throw IOException("PUT前head已改变，拒绝覆盖：$normalized")
            val put = request(normalized).put(text.toRequestBody(JSON))
            if (actual == null) put.header("If-None-Match", "*") else actual.etag?.let { put.header("If-Match", it) }
            try {
                writeHttp.newCall(put.build()).execute().use { response ->
                    if (response.code !in setOf(200, 201, 204)) throw httpFailure("PUT", normalized, response)
                }
            } catch (putFailure: IOException) {
                failure = putFailure
            }
            actual = get(normalized)
            if (!matches(actual, text)) throw IOException("正式head PUT后读回校验失败：$normalized", failure)
            confirmed(record, serialized, if (preferConditionalPut) "条件PUT(If-Match)+精确读回" else "PUT回退+精确读回")
        } catch (publicationFailure: IOException) {
            // A timeout can occur after a real commit. Confirm it before attempting any restoration.
            val readback = runCatching { get(normalized) }
            val actual = readback.getOrNull()
            if (readback.isSuccess && matches(actual, text)) {
                confirmed(record, serialized, "失败响应后的精确读回")
                return@synchronized
            }
            if (readback.isSuccess && matches(actual, record.oldText)) {
                pending(record, "提交失败，正式旧head保持可用：${publicationFailure.message}")
            } else if (restoreOwnedPartial(record, actual)) {
                pending(record, "提交失败，已恢复并读回旧head：${publicationFailure.message}")
            } else {
                pending(record, "提交失败，保留恢复记录供旧链读取；不删除正式head：${publicationFailure.message}")
            }
            throw publicationFailure
        }
    }

    private val JSON = "application/json; charset=utf-8".toMediaType()

    private fun normalize(path: String): String {
        val normalized = path.trim().trim('/')
        SnapshotHeadPublicationGuard.recoveryPath(normalized) // Only the known head filename is accepted.
        return normalized
    }

    private fun request(path: String) = Request.Builder().url(url(path))
        .header("Authorization", authorization).header("Accept-Encoding", "identity")

    private fun get(path: String, maxBytes: Int = MAX_HEAD_BYTES): Stored? =
        readHttp.newCall(request(path).get().build()).execute().use { response ->
            if (response.code == 404) {
                if (response.priorResponse != null) throw IOException("WebDAV下载跳转最终404，不能据此判定metadata不存在：$path")
                return null
            }
            if (response.code != 200) throw httpFailure("GET", path, response)
            val body = response.body ?: throw IOException("WebDAV GET缺少正文：$path")
            if (body.contentLength() > maxBytes) throw IOException("WebDAV GET正文过大：$path")
            val bytes = ByteArrayOutputStream()
            body.byteStream().use { input ->
                val buffer = ByteArray(8192)
                while (true) {
                    val count = input.read(buffer)
                    if (count < 0) break
                    if (bytes.size().toLong() + count > maxBytes) throw IOException("WebDAV GET正文超限：$path")
                    bytes.write(buffer, 0, count)
                }
            }
            val result = bytes.toByteArray()
            if (body.contentLength() >= 0 && result.size.toLong() != body.contentLength()) throw IOException("WebDAV GET正文截断：$path")
            val davUrl = url(path)
            // A signed-download/CDN ETag belongs to that URL, not necessarily to the original DAV resource.
            val davResponse = if (response.request.url == davUrl) response else
                generateSequence(response.priorResponse) { it.priorResponse }.lastOrNull { it.request.url == davUrl }
            Stored(result, davResponse?.header("ETag")?.takeIf { it.startsWith('"') && it.endsWith('"') && !it.startsWith("W/") })
        }

    private fun putNewVerified(path: String, text: String, maxBytes: Int) {
        var failure: IOException? = null
        try {
            writeHttp.newCall(request(path).header("If-None-Match", "*").put(text.toRequestBody(JSON)).build())
                .execute().use { response ->
                    if (response.code !in setOf(200, 201, 204)) throw httpFailure("create-only PUT", path, response)
                }
        } catch (writeFailure: IOException) {
            failure = writeFailure
        }
        if (!matches(get(path, maxBytes), text)) throw IOException("create-only PUT未精确读回：$path", failure)
    }

    private fun matches(stored: Stored?, text: String?): Boolean = if (text == null) stored == null else stored?.equalsText(text) == true
    private fun valid(stored: Stored?): Boolean = stored != null && runCatching { isValidHead(stored.text()) }.getOrDefault(false)
    private fun tempPath(record: Recovery): String = record.path.substringBeforeLast('/', "").let { parent ->
        val name = "databackup-head-tmp-${record.transactionId}.json"
        if (parent.isEmpty()) name else "$parent/$name"
    }

    private fun recovery(path: String): Pair<Recovery, String>? {
        val stored = get(SnapshotHeadPublicationGuard.recoveryPath(path), MAX_RECOVERY_BYTES) ?: return null
        try {
            val text = stored.text()
            val reader = JsonReader(text.reader()).apply { isLenient = false }
            val values = mutableMapOf<String, String?>()
            reader.beginObject()
            while (reader.hasNext()) {
                val field = reader.nextName()
                if (values.containsKey(field)) throw IOException("恢复记录重复字段：$field")
                when (field) {
                    "schemaVersion" -> {
                        if (reader.peek() != JsonToken.NUMBER || reader.nextString() != "1") throw IOException("恢复记录schemaVersion无效")
                        values[field] = "1"
                    }
                    "kind", "path", "transactionId", "newText", "newSha256" -> {
                        if (reader.peek() != JsonToken.STRING) throw IOException("恢复记录字段类型无效：$field")
                        values[field] = reader.nextString()
                    }
                    "oldText", "oldSha256" -> {
                        if (reader.peek() == JsonToken.NULL) { reader.nextNull(); values[field] = null }
                        else {
                            if (reader.peek() != JsonToken.STRING) throw IOException("恢复记录字段类型无效：$field")
                            values[field] = reader.nextString()
                        }
                    }
                    else -> throw IOException("恢复记录未知字段：$field")
                }
            }
            reader.endObject()
            if (reader.peek() != JsonToken.END_DOCUMENT || values.keys != setOf("schemaVersion", "kind", "path", "transactionId", "oldText", "oldSha256", "newText", "newSha256")) {
                throw IOException("恢复记录缺字段/尾随内容")
            }
            val record = Recovery(path = values.getValue("path")!!, kind = values.getValue("kind")!!,
                transactionId = values.getValue("transactionId")!!, oldText = values.getValue("oldText"), oldSha256 = values.getValue("oldSha256"),
                newText = values.getValue("newText")!!, newSha256 = values.getValue("newSha256")!!)
            if (record.kind != KIND || record.path != path || UUID.fromString(record.transactionId).toString() != record.transactionId ||
                record.newSha256 != sha256(record.newText) || !isValidHead(record.newText) ||
                record.newText.toByteArray(Charsets.UTF_8).size > MAX_HEAD_BYTES ||
                (record.oldText == null) != (record.oldSha256 == null) ||
                record.oldText?.let { record.oldSha256 != sha256(it) || !isValidHead(it) || it.toByteArray(Charsets.UTF_8).size > MAX_HEAD_BYTES } == true) {
                throw IOException("恢复记录路径/哈希/head校验失败")
            }
            return record to text
        } catch (failure: Exception) {
            throw IOException("head恢复记录不可解析，禁止覆盖/维护：$path", failure)
        }
    }

    /**
     * 合规清理已可安全结案的残留恢复记录，供后续备份或维护前调用。
     * 仅在正式 head 已确认提交、保持旧根或可安全恢复半写旧根时清理恢复记录；
     * 若存在第三方冲突或未知损坏则抛错拒绝清理。
     */
    fun settleRecovery(path: String): Boolean = synchronized(publicationLock) {
        val normalized = normalize(path)
        val (record, serialized) = recovery(normalized) ?: return@synchronized false
        val current = get(normalized)
        when {
            matches(current, record.newText) -> {
                confirmed(record, serialized, "显式合规清理（已提交）")
                requireSidecarRemoved(normalized)
                true
            }
            matches(current, record.oldText) || restoreOwnedPartial(record, current) -> {
                cleanup(record, serialized)
                requireSidecarRemoved(normalized)
                true
            }
            resumeInitialPartial(record, current) -> {
                confirmed(record, serialized, "显式合规清理（首次发布原事务完成）")
                requireSidecarRemoved(normalized)
                true
            }
            else -> throw IOException("存在未解决head事务 ${record.transactionId}，禁止清理恢复记录：$normalized")
        }
    }

    private fun settlePrevious(
        path: String,
        desired: String,
        enforceExpected: Boolean,
        expectedOldText: String?,
    ) {
        val (record, serialized) = recovery(path) ?: return
        val current = get(path)
        when {
            matches(current, record.newText) -> {
                confirmed(record, serialized, "重启后发现已提交")
                if (desired == record.newText) return
                requireSidecarRemoved(path)
                // If the caller already observed the committed head via CAS, allow the next backup to proceed.
                if (enforceExpected && expectedOldText == record.newText) return
                // A coordinator may compensate after its post-commit metadata verification fails.
                // Only the exact persisted previous body is an allowed rollback; a new UUID still requires refresh.
                if (desired == record.oldText) return
                throw IOException("此前head已提交并恢复，请刷新快照后重试：$path")
            }
            matches(current, record.oldText) || restoreOwnedPartial(record, current) -> {
                cleanup(record, serialized)
                requireSidecarRemoved(path)
            }
            resumeInitialPartial(record, current) -> {
                confirmed(record, serialized, "首次发布中断后完成原事务")
                if (desired == record.newText) return
                requireSidecarRemoved(path)
                if (enforceExpected && expectedOldText == record.newText) return
                throw IOException("首次head中断事务已完成，请刷新快照后重试：$path")
            }
            else -> throw IOException("存在未解决head事务 ${record.transactionId}，旧根仍保留，禁止覆盖：$path")
        }
    }

    private fun requireSidecarRemoved(path: String) {
        if (get(SnapshotHeadPublicationGuard.recoveryPath(path), MAX_RECOVERY_BYTES) != null) throw IOException("恢复记录尚未清理，禁止重复提交：$path")
    }

    /** Restore only recognizable bytes from this transaction, never valid third-party heads or unknown corruption. */
    private fun restoreOwnedPartial(record: Recovery, observed: Stored?): Boolean {
        if (record.oldText == null || observed == null || valid(observed)) return false
        val expected = record.newText.toByteArray(Charsets.UTF_8)
        if (observed.bytes.isEmpty() || observed.bytes.size >= expected.size || !expected.copyOf(observed.bytes.size).contentEquals(observed.bytes)) return false
        return runCatching {
            val latest = get(record.path) ?: return@runCatching false
            if (!latest.bytes.contentEquals(observed.bytes)) return@runCatching matches(latest, record.oldText)
            val restore = request(record.path).put(record.oldText.toRequestBody(JSON))
            latest.etag?.let { restore.header("If-Match", it) }
            runCatching { writeHttp.newCall(restore.build()).execute().use { response ->
                if (response.code !in setOf(200, 201, 204)) throw httpFailure("恢复旧head PUT", record.path, response)
            } }
            matches(get(record.path), record.oldText)
        }.getOrDefault(false)
    }

    private fun resumeInitialPartial(record: Recovery, observed: Stored?): Boolean {
        if (record.oldText != null || observed == null || valid(observed)) return false
        val expected = record.newText.toByteArray(Charsets.UTF_8)
        if (observed.bytes.isEmpty() || observed.bytes.size >= expected.size || !expected.copyOf(observed.bytes.size).contentEquals(observed.bytes)) return false
        return runCatching {
            val latest = get(record.path) ?: return@runCatching false
            if (!latest.bytes.contentEquals(observed.bytes)) return@runCatching matches(latest, record.newText)
            val resume = request(record.path).put(record.newText.toRequestBody(JSON))
            latest.etag?.let { resume.header("If-Match", it) }
            runCatching { writeHttp.newCall(resume.build()).execute().use { response ->
                if (response.code !in setOf(200, 201, 204)) throw httpFailure("首次head原事务恢复PUT", record.path, response)
            } }
            matches(get(record.path), record.newText)
        }.getOrDefault(false)
    }

    private fun pending(record: Recovery, reason: String) = report("head发布待恢复 planId=${record.transactionId} path=${record.path} $reason；恢复记录保留，GC零删除")
    private fun confirmed(record: Recovery, serialized: String, mode: String) {
        report("head发布已提交 planId=${record.transactionId} path=${record.path} mode=$mode 新正文SHA256=${record.newSha256}")
        cleanup(record, serialized)
    }

    private fun cleanup(record: Recovery, serialized: String) {
        // Only the unique temporary head and our exact recovery record are ever removed. Never DELETE the formal head.
        runCatching { delete(tempPath(record)) }.onFailure { report("head发布 planId=${record.transactionId} 临时文件清理失败：${it.message}") }
        runCatching {
            val path = SnapshotHeadPublicationGuard.recoveryPath(record.path)
            val stored = get(path, MAX_RECOVERY_BYTES) ?: return@runCatching
            if (!matches(stored, serialized)) throw IOException("恢复记录已改变，拒绝清理：$path")
            try {
                delete(path, stored.etag)
            } catch (conditionalFailure: IOException) {
                if (stored.etag == null) throw conditionalFailure
                // Some WebDAV servers reject DELETE with If-Match; re-verify exact body before fallback DELETE.
                val rechecked = get(path, MAX_RECOVERY_BYTES) ?: return@runCatching
                if (!matches(rechecked, serialized)) throw IOException("恢复记录已改变，拒绝降级清理：$path", conditionalFailure)
                delete(path, null)
            }
            if (get(path, MAX_RECOVERY_BYTES) != null) throw IOException("恢复记录删除后仍存在：$path")
        }.onFailure { report("head发布 planId=${record.transactionId} 恢复记录清理失败（不推翻已确认提交）：${it.message}") }
    }

    private fun delete(path: String, etag: String? = null) {
        val request = request(path).delete()
        etag?.let { request.header("If-Match", it) }
        writeHttp.newCall(request.build()).execute().use { response ->
            if (response.code != 404 && response.code !in setOf(200, 204)) throw httpFailure("DELETE临时元数据", path, response)
        }
    }

    private fun httpFailure(operation: String, path: String, response: Response): IOException {
        val detail = runCatching { response.peekBody(4096).string().replace(Regex("[\\r\\n\\t]+"), " ").take(4096) }.getOrDefault("")
        return IOException("WebDAV $operation failed for $path: HTTP ${response.code} ${response.message} body=$detail")
    }
}
