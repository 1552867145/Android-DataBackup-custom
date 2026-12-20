package com.xayah.core.network.client

import com.google.gson.JsonParser
import com.xayah.core.util.FileSnapshotChainUtil
import com.xayah.core.util.SnapshotHeadPublicationGuard
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.Interceptor
import okhttp3.OkHttpClient
import okhttp3.Protocol
import okhttp3.Request
import okhttp3.Response
import okhttp3.ResponseBody.Companion.toResponseBody
import okio.Buffer
import org.junit.Assert.*
import org.junit.Test
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.io.InputStream
import java.net.InetAddress
import java.net.ServerSocket
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicReference

/** Remote byte storage persists across fresh publisher instances, including failed and truncated writes. */
class WebDavTextPublisherTest {
    private val head = "fixture/.databackup/packages/com.test/0/.incremental-head.json"
    private val old = "{\"schemaVersion\":1,\"snapshots\":{\"user\":\"old\"}}"
    private val new = "{\"schemaVersion\":1,\"snapshots\":{\"user\":\"new\"}}"
    private val third = "{\"schemaVersion\":1,\"snapshots\":{\"user\":\"third\"}}"

    private enum class Move { FAIL, COMMIT_THEN_500, SUCCESS, THIRD_PARTY }
    private enum class Put { NORMAL, REJECT, PARTIAL, PARTIAL_AND_REJECT_ROLLBACK, COMMIT_THEN_LOST_RESPONSE }
    private data class WireReply(val status: Int, val body: ByteArray = byteArrayOf(), val headers: Map<String, String> = emptyMap())
    /** Plain sockets keep these Android-module JVM tests independent of the jdk.httpserver module. */
    private class SocketServer(private val respond: (String, Map<String, String>) -> WireReply) : AutoCloseable {
        private val server = ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"))
        val port: Int get() = server.localPort
        private val failure = AtomicReference<Throwable?>()
        private val worker = Thread {
            while (!server.isClosed) {
                try {
                    server.accept().use { socket ->
                        socket.soTimeout = 5000
                        val input = socket.getInputStream().buffered()
                        val requestLine = line(input).split(' ')
                        val path = requestLine[1]
                        val headers = mutableMapOf<String, String>()
                        while (true) {
                            val value = line(input)
                            if (value.isEmpty()) break
                            headers[value.substringBefore(':').lowercase()] = value.substringAfter(':').trim()
                        }
                        val count = headers["content-length"]?.toInt() ?: 0
                        val body = ByteArray(count)
                        var offset = 0
                        while (offset < count) {
                            val read = input.read(body, offset, count - offset)
                            if (read < 0) throw IOException("fixture request body truncated")
                            offset += read
                        }
                        headers["_method"] = requestLine[0]
                        headers["_body"] = body.toString(Charsets.UTF_8)
                        val reply = respond(path, headers)
                        val head = buildString {
                            append("HTTP/1.1 ${reply.status} fixture\r\n")
                            append("Content-Length: ${reply.body.size}\r\nConnection: close\r\n")
                            reply.headers.forEach { (key, value) -> append("$key: $value\r\n") }
                            append("\r\n")
                        }.toByteArray(Charsets.UTF_8)
                        socket.getOutputStream().apply { write(head); write(reply.body); flush() }
                    }
                } catch (problem: Throwable) {
                    if (!server.isClosed) failure.set(problem)
                }
            }
        }.apply { isDaemon = true; name = "head-metadata-http-fixture"; start() }
        private fun line(input: InputStream): String {
            val bytes = ByteArrayOutputStream()
            while (true) {
                val value = input.read()
                if (value < 0) throw IOException("fixture request headers truncated")
                if (value == 10) return bytes.toByteArray().toString(Charsets.UTF_8).trimEnd('\r')
                if (bytes.size() > 64 * 1024) throw IOException("fixture request headers too large")
                bytes.write(value)
            }
        }
        override fun close() {
            server.close()
            worker.join(5000)
            failure.get()?.let { throw AssertionError("HTTP fixture failed", it) }
        }
    }
    private inner class Remote(initial: String? = old, val path: String = head) {
        val files = mutableMapOf<String, ByteArray>()
        val requests = mutableListOf<Request>()
        val logs = mutableListOf<String>()
        var move = Move.FAIL
        var put = Put.NORMAL
        var strongEtag = true
        var failCleanup = false
        var failSidecarWrite = false
        var failHeadReadAfterWrite = false
        var formalWrites = 0
        val sidecar = SnapshotHeadPublicationGuard.recoveryPath(path)

        init { if (initial != null) files[path] = initial.toByteArray() }
        fun stored(path: String = this.path): String? = files[path]?.toString(Charsets.UTF_8)
        fun publisher() = WebDavTextPublisher(
            http = OkHttpClient.Builder().addInterceptor(Interceptor { chain -> respond(chain.request()) })
                .followRedirects(false).followSslRedirects(false).build(),
            url = { "http://127.0.0.1:57935/dav/$it".toHttpUrl() }, authorization = "Basic fixture",
            isValidHead = { FileSnapshotChainUtil.parseHead(it) != null }, report = logs::add,
        )

        private fun respond(request: Request): Response {
            requests += request
            val requestPath = request.url.pathSegments.drop(1).joinToString("/")
            val bytes = request.body?.let { body -> Buffer().also(body::writeTo).readByteArray() } ?: byteArrayOf()
            var responseBytes = byteArrayOf()
            var code = when (request.method) {
                "GET" -> {
                    if (requestPath == path && formalWrites > 0 && failHeadReadAfterWrite) throw IOException("lost readback response")
                    responseBytes = files[requestPath] ?: byteArrayOf()
                    if (requestPath in files) 200 else 404
                }
                "PUT" -> {
                    if (request.header("If-None-Match") == "*" && requestPath in files) 412
                    else if (request.header("If-Match") != null && request.header("If-Match") != etag(files[requestPath])) 412
                    else if (requestPath == sidecar && failSidecarWrite) 500
                    else if (requestPath != path) { files[requestPath] = bytes; 201 }
                    else {
                        formalWrites++
                        when {
                            put == Put.REJECT -> 500
                            bytes.contentEquals(new.toByteArray()) && put in setOf(Put.PARTIAL, Put.PARTIAL_AND_REJECT_ROLLBACK) -> {
                                files[path] = bytes.copyOf(bytes.size / 2); 500
                            }
                            bytes.contentEquals(old.toByteArray()) && put == Put.PARTIAL_AND_REJECT_ROLLBACK -> 500
                            put == Put.COMMIT_THEN_LOST_RESPONSE -> {
                                files[path] = bytes
                                throw IOException("PUT committed, response lost")
                            }
                            else -> { files[path] = bytes; 204 }
                        }
                    }
                }
                "MOVE" -> when (move) {
                    Move.FAIL -> 500
                    Move.THIRD_PARTY -> { files[path] = third.toByteArray(); 500 }
                    Move.COMMIT_THEN_500, Move.SUCCESS -> {
                        files[path] = files.remove(requestPath) ?: throw IOException("missing MOVE source")
                        if (move == Move.SUCCESS) 201 else 500
                    }
                }
                "DELETE" -> {
                    if (failCleanup) 500
                    else if (request.header("If-Match") != null && request.header("If-Match") != etag(files[requestPath])) 412
                    else { files.remove(requestPath); 204 }
                }
                else -> 405
            }
            if (code >= 400) responseBytes = "fixture $code: rename unsupported".toByteArray()
            return Response.Builder().request(request).protocol(Protocol.HTTP_1_1).code(code).message("fixture")
                .body(responseBytes.toResponseBody()).header("Content-Length", responseBytes.size.toString()).apply {
                    if (request.method == "GET" && code == 200 && strongEtag) header("ETag", etag(responseBytes))
                }.build()
        }
        private fun etag(bytes: ByteArray?): String = "\"${bytes?.contentHashCode()}\""
        fun formalPutRequests() = requests.filter { it.method == "PUT" && it.url.pathSegments.drop(1).joinToString("/") == path }
        fun assertNoFormalDelete() = assertTrue(requests.none { it.method == "DELETE" && it.url.pathSegments.drop(1).joinToString("/") == path })
    }

    @Test fun firstBackupMove500FallsBackWithCreateOnlyPutAndExactReadback() {
        val remote = Remote(null)
        remote.publisher().replace(head, new)
        assertEquals(new, remote.stored())
        assertEquals("*", remote.formalPutRequests().single().header("If-None-Match"))
        assertFalse(remote.files.containsKey(remote.sidecar))
        assertEquals(setOf(head), remote.files.keys)
        remote.assertNoFormalDelete()
    }

    @Test fun existingHeadMove500UsesConditionalPutAndPreservesOtherObjects() {
        val remote = Remote()
        remote.files["fixture/objects/old.tar"] = byteArrayOf(1, 2, 3)
        remote.publisher().replace(head, new)
        assertEquals(new, remote.stored())
        assertNotNull(remote.formalPutRequests().single().header("If-Match"))
        assertArrayEquals(byteArrayOf(1, 2, 3), remote.files["fixture/objects/old.tar"])
        assertTrue(remote.logs.any { "PUT回退+精确读回" in it })
        remote.assertNoFormalDelete()
    }

    @Test fun backendWithoutStrongEtagStillUsesImmediatelyVerifiedOldBody() {
        val remote = Remote().apply { strongEtag = false }
        remote.publisher().replace(head, new)
        assertEquals(new, remote.stored())
        assertNull(remote.formalPutRequests().single().header("If-Match"))
        assertTrue(remote.requests.takeWhile { it !== remote.formalPutRequests().single() }.last().method == "GET")
        remote.assertNoFormalDelete()
    }

    @Test fun moveCommittedBut500DoesNotDuplicateFormalPut() {
        val remote = Remote().apply { move = Move.COMMIT_THEN_500 }
        remote.publisher().replace(head, new)
        assertEquals(new, remote.stored())
        assertTrue(remote.formalPutRequests().isEmpty())
        remote.assertNoFormalDelete()
    }

    @Test fun putCommittedButResponseLostIsConfirmedByReadingRealBytes() {
        val remote = Remote().apply { put = Put.COMMIT_THEN_LOST_RESPONSE }
        remote.publisher().replace(head, new)
        assertEquals(new, remote.stored())
        assertEquals(1, remote.formalWrites)
        assertFalse(remote.files.containsKey(remote.sidecar))
        remote.assertNoFormalDelete()
    }

    @Test fun successfulMoveStillRequiresExactReadback() {
        val remote = Remote().apply { move = Move.SUCCESS }
        remote.publisher().replace(head, new)
        assertEquals(new, remote.stored())
        assertTrue(remote.formalPutRequests().isEmpty())
        assertTrue(remote.logs.any { "新正文SHA256=" in it })
    }

    @Test fun partialPutIsActuallyPersistedThenOldHeadIsRestoredAndReadBack() {
        val remote = Remote().apply { put = Put.PARTIAL }
        assertThrows(IOException::class.java) { remote.publisher().replace(head, new) }
        assertEquals(old, remote.stored())
        assertEquals(2, remote.formalWrites)
        assertTrue(remote.files.containsKey(remote.sidecar))
        assertEquals(old, remote.publisher().read(head))
        remote.assertNoFormalDelete()
    }

    @Test fun partialPutAndFailedRollbackKeepOldRootReadableAfterRestart() {
        val remote = Remote().apply { put = Put.PARTIAL_AND_REJECT_ROLLBACK }
        remote.files["fixture/objects/old.tar"] = byteArrayOf(5, 6)
        assertThrows(IOException::class.java) { remote.publisher().replace(head, new) }
        assertNotEquals(old, remote.stored())
        assertTrue(new.startsWith(remote.stored()!!))
        assertTrue(remote.files.containsKey(remote.sidecar))
        assertEquals(old, remote.publisher().read(head))
        assertArrayEquals(byteArrayOf(5, 6), remote.files["fixture/objects/old.tar"])
        val pending = JsonParser.parseString(remote.stored(remote.sidecar)).asJsonObject
        assertEquals(old, pending.get("oldText").asString)
        assertEquals(new, pending.get("newText").asString)
        remote.assertNoFormalDelete()
    }

    @Test fun firstBackupPartialPutKeepsMissingOldRootAndNeverDeletesFormalHead() {
        val remote = Remote(null).apply { put = Put.PARTIAL }
        assertThrows(IOException::class.java) { remote.publisher().replace(head, new) }
        assertNotNull(remote.stored())
        assertNull(remote.publisher().read(head))
        assertTrue(remote.files.containsKey(remote.sidecar))
        remote.assertNoFormalDelete()
    }

    @Test fun interruptedFirstPublicationCanFinishItsOriginalTransactionOnRetry() {
        val remote = Remote(null).apply { put = Put.PARTIAL }
        assertThrows(IOException::class.java) { remote.publisher().replace(head, new) }
        remote.put = Put.NORMAL
        remote.publisher().replace(head, new)
        assertEquals(new, remote.stored())
        assertFalse(remote.files.containsKey(remote.sidecar))
        remote.assertNoFormalDelete()
    }

    @Test fun differentRetryCannotSilentlyReplaceInterruptedFirstTransaction() {
        val remote = Remote(null).apply { put = Put.PARTIAL }
        assertThrows(IOException::class.java) { remote.publisher().replace(head, new) }
        remote.put = Put.NORMAL
        assertThrows(IOException::class.java) { remote.publisher().replace(head, third) }
        assertEquals(new, remote.stored())
        assertEquals(new, remote.publisher().read(head))
        remote.publisher().replace(head, third)
        assertEquals(third, remote.stored())
        remote.assertNoFormalDelete()
    }

    @Test fun unreadableReadbackFailsExplicitlyInsteadOfFallingBackToOldRoot() {
        val remote = Remote().apply { failHeadReadAfterWrite = true }
        assertThrows(IOException::class.java) { remote.publisher().replace(head, new) }
        assertEquals(new, remote.stored())
        assertThrows(IOException::class.java) { remote.publisher().read(head) }
        assertTrue(remote.files.containsKey(remote.sidecar))
        remote.failHeadReadAfterWrite = false
        assertEquals(new, remote.publisher().read(head))
        remote.assertNoFormalDelete()
    }

    @Test fun rejectedPutNeverBreaksOldHeadOrClearsRecoveryRecord() {
        val remote = Remote().apply { put = Put.REJECT }
        assertThrows(IOException::class.java) { remote.publisher().replace(head, new) }
        assertEquals(old, remote.stored())
        assertEquals(old, remote.publisher().read(head))
        assertTrue(remote.files.containsKey(remote.sidecar))
    }

    @Test fun thirdPartyValidHeadIsNeverOverwrittenOrRolledBack() {
        val remote = Remote().apply { move = Move.THIRD_PARTY }
        assertThrows(IOException::class.java) { remote.publisher().replace(head, new) }
        assertEquals(third, remote.stored())
        assertEquals(third, remote.publisher().read(head))
        assertTrue(remote.formalPutRequests().isEmpty())
        remote.assertNoFormalDelete()
    }

    @Test fun immutableRecoveryMustBeVerifiedBeforeAnyFormalMoveOrPut() {
        val remote = Remote().apply { failSidecarWrite = true }
        assertThrows(IOException::class.java) { remote.publisher().replace(head, new) }
        assertEquals(old, remote.stored())
        assertTrue(remote.requests.none { it.method == "MOVE" })
        assertTrue(remote.formalPutRequests().isEmpty())
    }

    @Test fun cleanupFailureCannotUndoAConfirmedCommitAndPendingRecordRemainsVisible() {
        val remote = Remote().apply { failCleanup = true }
        remote.publisher().replace(head, new)
        assertEquals(new, remote.stored())
        assertEquals(new, remote.publisher().read(head))
        assertTrue(remote.files.containsKey(remote.sidecar))
        assertTrue(remote.logs.any { "不推翻已确认提交" in it })
        assertEquals(1, remote.formalWrites)
        remote.publisher().replace(head, new) // Idempotent confirmed result, despite cleanup failure.
        assertEquals(1, remote.formalWrites)
        remote.assertNoFormalDelete()
    }

    @Test fun pendingConfirmedHeadAllowsExactPreviousBodyCompensationAfterCleanupRecovers() {
        val remote = Remote().apply { failCleanup = true }
        remote.publisher().replace(head, new)
        assertEquals(new, remote.stored())
        assertTrue(remote.files.containsKey(remote.sidecar))
        remote.failCleanup = false
        remote.publisher().replace(head, old)
        assertEquals(old, remote.stored())
        assertEquals(old, remote.publisher().read(head))
        assertFalse(remote.files.containsKey(remote.sidecar))
        remote.assertNoFormalDelete()
    }

    @Test fun pendingConfirmedHeadDoesNotAcceptAnUnrelatedRetryAfterCleanupRecovers() {
        val remote = Remote().apply { failCleanup = true }
        remote.publisher().replace(head, new)
        remote.failCleanup = false
        assertThrows(IOException::class.java) { remote.publisher().replace(head, third) }
        assertEquals(new, remote.stored())
        assertEquals(1, remote.formalWrites)
        remote.assertNoFormalDelete()
    }

    @Test fun pendingPartialCanBeRestoredBeforeAUserRetries() {
        val remote = Remote().apply { put = Put.PARTIAL_AND_REJECT_ROLLBACK }
        assertThrows(IOException::class.java) { remote.publisher().replace(head, new) }
        remote.put = Put.NORMAL
        remote.publisher().replace(head, new)
        assertEquals(new, remote.stored())
        assertFalse(remote.files.containsKey(remote.sidecar))
        remote.assertNoFormalDelete()
    }

    @Test fun versionHeadUsesTheSameRecoveryAndFallbackProtocol() {
        val versionHead = "fixture/apps/com.test/20261219/.incremental-head.json"
        val remote = Remote(path = versionHead)
        remote.publisher().replace(versionHead, new)
        assertEquals(new, remote.stored())
        assertEquals(new, remote.publisher().read(versionHead))
        assertTrue(remote.requests.any { it.url.pathSegments.last().startsWith("databackup-head-tmp-") })
        assertTrue(remote.requests.none { it.url.pathSegments.last().startsWith("..") })
        remote.assertNoFormalDelete()
    }

    @Test fun malformedRecoveryRecordRejectsAllMutations() {
        val remote = Remote()
        remote.files[remote.sidecar] = "{\"schemaVersion\":1}".toByteArray()
        assertThrows(IOException::class.java) { remote.publisher().replace(head, new) }
        assertThrows(IOException::class.java) { remote.publisher().read(head) }
        assertTrue(remote.requests.all { it.method == "GET" })
        assertEquals(old, remote.stored())
    }

    @Test fun normalHeadReadOnlyFetchesSmallSidecarAndHead() {
        val remote = Remote()
        assertEquals(old, remote.publisher().read(head))
        assertEquals(2, remote.requests.size)
        assertTrue(remote.requests.all { it.method == "GET" })
        assertTrue(remote.requests.none { "objects" in it.url.pathSegments })
    }

    @Test fun malformedFormalHeadWithoutRecoveryIsRejected() {
        val remote = Remote("{bad")
        assertThrows(IOException::class.java) { remote.publisher().read(head) }
        assertTrue(remote.requests.all { it.method == "GET" })
    }

    @Test fun metadataDownloadRedirectIsReadButNeverLeaksAuthorizationToAnotherHost() {
        val originAuthorization = AtomicReference<String?>()
        val targetAuthorization = AtomicReference<String?>("not-called")
        SocketServer { _, headers ->
            targetAuthorization.set(headers["authorization"])
            WireReply(200, old.toByteArray())
        }.use { download ->
            SocketServer { path, headers ->
                originAuthorization.set(headers["authorization"])
                if (path.endsWith(SnapshotHeadPublicationGuard.RECOVERY_FILE_NAME)) WireReply(404)
                else WireReply(302, headers = mapOf("Location" to "http://localhost:${download.port}/content"))
            }.use { origin ->
                val publisher = WebDavTextPublisher(OkHttpClient.Builder().followRedirects(false).followSslRedirects(false).build(),
                    { "http://127.0.0.1:${origin.port}/dav/$it".toHttpUrl() }, "Basic fixture-secret",
                    { FileSnapshotChainUtil.parseHead(it) != null })
                assertEquals(old, publisher.read(head))
                assertEquals("Basic fixture-secret", originAuthorization.get())
                assertNull(targetAuthorization.get())
            }
        }
    }

    @Test fun redirectedDownload404NeverMeansMissingHeadOrRecoveryRecord() {
        for (missingSidecar in listOf(false, true)) {
            val writes = mutableListOf<String>()
            SocketServer { _, _ -> WireReply(404) }.use { download ->
                SocketServer { path, _ ->
                    if (!missingSidecar && path.endsWith(SnapshotHeadPublicationGuard.RECOVERY_FILE_NAME)) WireReply(404)
                    else WireReply(302, headers = mapOf("Location" to "http://localhost:${download.port}/expired"))
                }.use { origin ->
                    val publisher = WebDavTextPublisher(OkHttpClient.Builder().addInterceptor { chain ->
                        if (chain.request().method != "GET") writes.add(chain.request().method)
                        chain.proceed(chain.request())
                    }.build(), { "http://127.0.0.1:${origin.port}/dav/$it".toHttpUrl() }, "Basic fixture-secret",
                        { FileSnapshotChainUtil.parseHead(it) != null })
                    assertThrows(IOException::class.java) { publisher.read(head) }
                    assertThrows(IOException::class.java) { publisher.replace(head, new) }
                    assertTrue(writes.isEmpty())
                }
            }
        }
    }

    @Test fun signedDownloadEtagIsNeverUsedAsTheOriginalDavCondition() {
        for (hasDavEtag in listOf(false, true)) {
            val files = ConcurrentHashMap<String, String>().apply { put(".incremental-head.json", old) }
            val formalConditions = CopyOnWriteArrayList<String?>()
            SocketServer { path, _ ->
                val text = files[path.substringAfter("?name=")]
                if (text == null) WireReply(404) else WireReply(200, text.toByteArray(), mapOf("ETag" to "\"cdn-only-etag\""))
            }.use { download ->
                SocketServer { path, headers ->
                    val name = path.substringAfterLast('/')
                    when (headers["_method"]) {
                        "GET" -> {
                            val text = files[name]
                            if (text == null) WireReply(404) else WireReply(302, headers = buildMap {
                                put("Location", "http://localhost:${download.port}/content?name=$name")
                                if (hasDavEtag) put("ETag", "\"dav-${text.hashCode()}\"")
                            })
                        }
                        "PUT" -> {
                            if (name == ".incremental-head.json") formalConditions.add(headers["if-match"])
                            files[name] = headers.getValue("_body")
                            WireReply(204)
                        }
                        "MOVE" -> WireReply(500, "rename unsupported".toByteArray())
                        "DELETE" -> { files.remove(name); WireReply(204) }
                        else -> WireReply(405)
                    }
                }.use { origin ->
                    val publisher = WebDavTextPublisher(OkHttpClient(),
                        { "http://127.0.0.1:${origin.port}/dav/$it".toHttpUrl() }, "Basic fixture-secret",
                        { FileSnapshotChainUtil.parseHead(it) != null })
                    publisher.replace(head, new)
                    assertEquals(new, files[".incremental-head.json"])
                    assertEquals(listOf(if (hasDavEtag) "\"dav-${old.hashCode()}\"" else null), formalConditions)
                    assertFalse(formalConditions.contains("\"cdn-only-etag\""))
                }
            }
        }
    }

    @Test
    fun replaceIfMatchRejectsConcurrentExternalModification() {
        val remote = Remote(initial = third)
        val failure = assertThrows(IOException::class.java) {
            remote.publisher().replaceIfMatch(head, old, new)
        }
        assertTrue(failure.message!!.contains("CAS"))
        assertEquals(third, remote.stored())
        assertNull(remote.stored(remote.sidecar))
    }

    @Test
    fun replaceIfMatchPrefersConditionalPutOverUnconditionalMoveWhenStrongEtagPresent() {
        val remote = Remote(initial = old).apply {
            move = Move.SUCCESS
            strongEtag = true
        }
        remote.publisher().replaceIfMatch(head, old, new)
        assertEquals(new, remote.stored())
        assertTrue(remote.requests.none { it.method == "MOVE" })
        val formalPut = remote.requests.single { it.method == "PUT" && it.url.encodedPath.endsWith("/.incremental-head.json") }
        assertNotNull(formalPut.header("If-Match"))
    }

    @Test
    fun replaceIfMatchFirstCreateUsesNoOverwriteMoveAndIfNoneMatchPut() {
        val remote = Remote(initial = null).apply {
            move = Move.FAIL
        }
        remote.publisher().replaceIfMatch(head, null, new)
        assertEquals(new, remote.stored())
        val moveReq = remote.requests.single { it.method == "MOVE" }
        assertEquals("F", moveReq.header("Overwrite"))
        val formalPut = remote.requests.single { it.method == "PUT" && it.url.encodedPath.endsWith("/.incremental-head.json") }
        assertEquals("*", formalPut.header("If-None-Match"))
    }

    @Test
    fun pendingConfirmedRecoveryDoesNotBlockSubsequentCasBackup() {
        val remote = Remote(initial = old).apply { failCleanup = true }
        remote.publisher().replaceIfMatch(head, old, new)
        assertEquals(new, remote.stored())
        assertTrue(remote.files.containsKey(remote.sidecar))

        // Cleanup recovers; next backup observed `new` and publishes `third` via CAS.
        remote.failCleanup = false
        remote.publisher().replaceIfMatch(head, new, third)
        assertEquals(third, remote.stored())
        assertFalse(remote.files.containsKey(remote.sidecar))
        remote.assertNoFormalDelete()
    }

    @Test
    fun settleRecoveryCleansPendingConfirmedRecordAndReturnsTrue() {
        val remote = Remote(initial = old).apply { failCleanup = true }
        remote.publisher().replaceIfMatch(head, old, new)
        assertTrue(remote.files.containsKey(remote.sidecar))

        remote.failCleanup = false
        assertTrue(remote.publisher().settleRecovery(head))
        assertFalse(remote.files.containsKey(remote.sidecar))
        assertFalse(remote.publisher().settleRecovery(head))
        assertEquals(new, remote.stored())
    }
}
