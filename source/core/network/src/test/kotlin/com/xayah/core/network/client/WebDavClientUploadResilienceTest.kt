package com.xayah.core.network.client

import com.xayah.core.model.CloudType
import com.xayah.core.model.database.CloudEntity
import com.xayah.core.model.database.WebDAVExtra
import com.xayah.core.network.io.CountingFileRequestBody
import com.xayah.core.util.SnapshotRemoteStore
import com.xayah.core.util.UploadPacer
import okhttp3.Interceptor
import okhttp3.OkHttpClient
import okhttp3.Protocol
import okhttp3.Request
import okhttp3.Response
import okhttp3.ResponseBody.Companion.toResponseBody
import okio.Buffer
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.ByteArrayOutputStream
import java.io.EOFException
import java.io.File
import java.io.IOException
import java.io.InputStream
import java.net.InetAddress
import java.net.ServerSocket
import java.net.SocketException
import java.nio.file.Files
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger

class WebDavClientUploadResilienceTest {

    private data class RecordedRequest(val method: String, val path: String, val depth: String?, val ifNoneMatch: String?)

    private class FakeWebDavBackend(
        private val basePrefix: String = "/dav",
    ) {
        val dirs = linkedSetOf("")
        val files = linkedMapOf<String, ByteArray>()
        val requests = CopyOnWriteArrayList<RecordedRequest>()
        var customHandler: ((RecordedRequest, ByteArray) -> Response?)? = null

        fun addDirTree(path: String) {
            var cur = ""
            path.trim('/').split('/').filter { it.isNotEmpty() }.forEach { seg ->
                cur = if (cur.isEmpty()) seg else "$cur/$seg"
                dirs += cur
            }
        }

        private fun relativePath(request: Request): String {
            val raw = request.url.encodedPath
            val decoded = raw.removePrefix(basePrefix).trim('/').split('/')
                .filter { it.isNotEmpty() }
                .joinToString("/") { java.net.URLDecoder.decode(it, "UTF-8") }
            return decoded
        }

        private fun parentOf(path: String): String {
            val idx = path.lastIndexOf('/')
            return if (idx <= 0) "" else path.substring(0, idx)
        }

        fun xmlFor(paths: List<Pair<String, Boolean>>): String = buildString {
            append("""<?xml version="1.0" encoding="utf-8"?><d:multistatus xmlns:d="DAV:">""")
            paths.forEach { (rel, isDir) ->
                val href = if (rel.isEmpty()) "$basePrefix/" else "$basePrefix/$rel" + if (isDir) "/" else ""
                append("<d:response><d:href>").append(href).append("</d:href><d:propstat><d:prop>")
                if (isDir) {
                    append("<d:resourcetype><d:collection/></d:resourcetype>")
                } else {
                    val size = files[rel]?.size ?: 0
                    append("<d:resourcetype/><d:getcontentlength>").append(size).append("</d:getcontentlength>")
                }
                append("</d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response>")
            }
            append("</d:multistatus>")
        }

        fun response(request: Request, code: Int, body: String = "", headers: Map<String, String> = emptyMap()): Response =
            Response.Builder()
                .request(request)
                .protocol(Protocol.HTTP_1_1)
                .code(code)
                .message("fixture-$code")
                .body(body.toByteArray(Charsets.UTF_8).toResponseBody())
                .apply { headers.forEach { (k, v) -> header(k, v) } }
                .build()

        fun interceptor(): Interceptor = Interceptor { chain ->
            val req = chain.request()
            val rel = relativePath(req)
            val rec = RecordedRequest(req.method, rel, req.header("Depth"), req.header("If-None-Match"))
            requests += rec
            val bodyBytes = req.body?.let { body ->
                Buffer().also { body.writeTo(it) }.readByteArray()
            } ?: byteArrayOf()

            customHandler?.invoke(rec, bodyBytes)?.let { return@Interceptor it }

            when (req.method) {
                "PROPFIND" -> {
                    val depth = req.header("Depth") ?: "0"
                    val isDir = rel in dirs
                    val isFile = rel in files
                    if (!isDir && !isFile) {
                        response(req, 404)
                    } else if (depth == "0" || isFile) {
                        response(req, 207, xmlFor(listOf(rel to isDir)))
                    } else {
                        val children = mutableListOf(rel to true)
                        dirs.filter { it != rel && parentOf(it) == rel }.forEach { children += it to true }
                        files.keys.filter { parentOf(it) == rel }.forEach { children += it to false }
                        response(req, 207, xmlFor(children))
                    }
                }
                "MKCOL" -> {
                    val parent = parentOf(rel)
                    when {
                        rel in dirs || rel in files -> response(req, 405)
                        parent.isNotEmpty() && parent !in dirs -> response(req, 409)
                        else -> {
                            dirs += rel
                            response(req, 201)
                        }
                    }
                }
                "PUT" -> {
                    val parent = parentOf(rel)
                    when {
                        parent.isNotEmpty() && parent !in dirs -> response(req, 409)
                        req.header("If-None-Match") == "*" && rel in files -> response(req, 412)
                        else -> {
                            files[rel] = bodyBytes
                            response(req, 201)
                        }
                    }
                }
                "GET" -> {
                    val content = files[rel]
                    if (content == null) response(req, 404)
                    else Response.Builder()
                        .request(req).protocol(Protocol.HTTP_1_1).code(200).message("OK")
                        .body(content.toResponseBody()).build()
                }
                "DELETE" -> {
                    val removedFile = files.remove(rel) != null
                    val removedDir = dirs.remove(rel)
                    if (removedFile || removedDir) response(req, 204) else response(req, 404)
                }
                else -> response(req, 405)
            }
        }
    }

    private fun newClient(
        backend: FakeWebDavBackend,
        sleeps: MutableList<Long> = mutableListOf(),
        logs: MutableList<String> = mutableListOf(),
        host: String = "http://127.0.0.1:5244/dav",
    ): Pair<WebDAVClientImpl, UploadPacer> {
        val policy = WebDavRetryPolicy(
            jitterUnitRandom = { 0.0 },
            sleeper = { sleeps += it },
        )
        val pacer = UploadPacer(
            baseInterPartDelayMs = 0L,
            jitterUnitRandom = { 0.0 },
            sleeper = { sleeps += it },
        )
        val entity = CloudEntity(
            name = "test",
            type = CloudType.WEBDAV,
            host = host,
            user = "u",
            pass = "p",
            remote = "backup",
            extra = "{}",
            activated = true,
        )
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = policy,
            uploadPacer = pacer,
            logger = { logs += it },
            partialConfirmDelaysMs = longArrayOf(10L, 20L),
            sizeCheckDelaysMs = longArrayOf(10L, 20L),
            circuitBreaker = WebDavCircuitBreaker(sleeper = { sleeps += it }),
        )
        client.connectForTest(OkHttpClient.Builder().addInterceptor(backend.interceptor()).build())
        return client to pacer
    }

    private fun tempFile(name: String, content: String): File {
        val dir = Files.createTempDirectory("webdav-resilience").toFile().apply { deleteOnExit() }
        return File(dir, name).apply { writeText(content); deleteOnExit() }
    }

    @Test
    fun m1LeafFirstMkdirsAndSessionCacheEliminateRepeatedPropfindsAndSelfHealExternalDelete() {
        val backend = FakeWebDavBackend()
        // Pre-create 7 ancestor levels; only the 8th leaf object dir is missing.
        val deepParent = "root/backup/.databackup/packages/com.app/0/objects"
        backend.addDirTree(deepParent)
        val leafDir = "$deepParent/obj1_base"

        val (client, _) = newClient(backend)
        client.mkdirsStrict(leafDir)

        // Leaf-first should have issued ONLY 1 PROPFIND (leaf 404) + 1 MKCOL (leaf 201), NOT 8 PROPFINDs!
        assertEquals(1, backend.requests.count { it.method == "PROPFIND" })
        assertEquals(1, backend.requests.count { it.method == "MKCOL" })
        assertTrue(leafDir in client.knownExistingDirsSnapshot())
        assertTrue(deepParent in client.knownExistingDirsSnapshot())

        // Upload 5 parts using M2 options -> 0 extra PROPFIND for dirs AND 0 initial existsStrict PROPFIND!
        backend.requests.clear()
        val opts = SnapshotRemoteStore.UploadOptions(skipInitialExistsCheck = true, ownedUnreferencedTarget = true)
        for (i in 1..5) {
            val file = tempFile("user.tar.zst.part.aa$i", "payload-$i")
            client.uploadNewFileStrict(file, leafDir, opts)
        }
        assertEquals(0, backend.requests.count { it.method == "MKCOL" })
        assertEquals(5, backend.requests.count { it.method == "PUT" })
        // Only 1 post-PUT requireRemoteSize PROPFIND per part = 5 total (previously ~50+ PROPFINDs!)
        assertEquals(5, backend.requests.count { it.method == "PROPFIND" })
        assertTrue(backend.requests.filter { it.method == "PROPFIND" }.all { it.path.contains("part.aa") })

        // Simulate external deletion of the cached leaf directory: next PUT gets 409, invalidates cache, recreates dir, succeeds!
        backend.dirs.remove(leafDir)
        backend.requests.clear()
        val part6 = tempFile("user.tar.zst.part.aa6", "payload-6")
        client.uploadNewFileStrict(part6, leafDir, opts)
        assertTrue(leafDir in backend.dirs)
        assertArrayEquals("payload-6".toByteArray(), backend.files["$leafDir/user.tar.zst.part.aa6"])
        assertEquals(1, backend.requests.count { it.method == "MKCOL" && it.path == leafDir })
    }

    @Test
    fun b1Handles418And429WithRetryAfterAndConsecutive500EscalationAndZeroRetriesOnNonRetryable() {
        val backend = FakeWebDavBackend()
        val dir = "backup/objects/obj_b1"
        backend.addDirTree(dir)
        val sleeps = mutableListOf<Long>()
        val (client, pacer) = newClient(backend, sleeps = sleeps)
        val file = tempFile("part.aaa", "hello-world-data")
        val opts = SnapshotRemoteStore.UploadOptions(skipInitialExistsCheck = true, ownedUnreferencedTarget = true)

        // 1) 418 followed by 429 (Retry-After: 90) -> succeeds on 3rd attempt with long backoffs (30s, 90s)
        val putCount = AtomicInteger(0)
        backend.customHandler = { rec, _ ->
            if (rec.method == "PUT" && rec.path == "$dir/part.aaa") {
                when (putCount.incrementAndGet()) {
                    1 -> backend.response(Request.Builder().url("http://127.0.0.1:5244/dav/${rec.path}").build(), 418, "WAF blocked")
                    2 -> backend.response(
                        Request.Builder().url("http://127.0.0.1:5244/dav/${rec.path}").build(),
                        429,
                        "Too Many Requests",
                        mapOf("Retry-After" to "90"),
                    )
                    else -> null
                }
            } else null
        }
        client.uploadNewFileStrict(file, dir, opts)
        assertEquals(3, putCount.get())
        assertEquals(listOf(30_000L, 90_000L), sleeps)
        assertTrue("Pacer should have throttled after 418/429", pacer.snapshot().currentInterPartDelayMs >= 10_000L)

        // 2) Consecutive 500s escalate from medium (5s) to long backoff tier (60s at attempt 1)
        sleeps.clear()
        val put500Count = AtomicInteger(0)
        val file2 = tempFile("part.aab", "second-part")
        backend.customHandler = { rec, _ ->
            if (rec.method == "PUT" && rec.path == "$dir/part.aab") {
                if (put500Count.incrementAndGet() <= 2) {
                    backend.response(Request.Builder().url("http://127.0.0.1:5244/dav/${rec.path}").build(), 500, "ISE")
                } else null
            } else null
        }
        client.uploadNewFileStrict(file2, dir, opts)
        assertEquals(3, put500Count.get())
        assertEquals(listOf(5_000L, 60_000L), sleeps)

        // 3) Non-retryable codes (401, 403, 412, 413) fail immediately with ZERO retries and ZERO deletes
        for (code in listOf(401, 403, 412, 413)) {
            sleeps.clear()
            backend.requests.clear()
            val badFile = tempFile("bad_$code.part", "data")
            backend.customHandler = { rec, _ ->
                if (rec.method == "PUT" && rec.path == "$dir/bad_$code.part") {
                    backend.response(Request.Builder().url("http://127.0.0.1:5244/dav/${rec.path}").build(), code, "denied")
                } else null
            }
            val ex = assertThrows(WebDavHttpException::class.java) {
                client.uploadNewFileStrict(badFile, dir, opts)
            }
            assertEquals(code, ex.statusCode)
            assertEquals("HTTP $code must have 0 retries", 1, backend.requests.count { it.method == "PUT" })
            assertEquals("HTTP $code must have 0 deletes", 0, backend.requests.count { it.method == "DELETE" })
            assertTrue("HTTP $code must not sleep", sleeps.isEmpty())
        }
    }

    @Test
    fun b1MetadataRequestsBackoffOn418AndRecover() {
        val backend = FakeWebDavBackend()
        val dir = "backup/meta"
        backend.addDirTree(dir)
        val sleeps = mutableListOf<Long>()
        val (client, _) = newClient(backend, sleeps = sleeps)

        val propfindHits = AtomicInteger(0)
        backend.customHandler = { rec, _ ->
            if (rec.method == "PROPFIND" && propfindHits.incrementAndGet() == 1) {
                backend.response(Request.Builder().url("http://127.0.0.1:5244/dav/${rec.path}").build(), 418, "WAF")
            } else null
        }

        val entries = client.listEntriesStrict(dir)
        assertTrue(entries != null && entries.isEmpty())
        assertEquals(2, propfindHits.get())
        assertEquals(listOf(30_000L), sleeps)
    }

    @Test
    fun p2CleansOwnedTruncatedAndZeroBytePartialsAndAcceptsLostResponseFullWrite() {
        val backend = FakeWebDavBackend()
        val dir = "backup/objects/obj_p2"
        backend.addDirTree(dir)
        val sleeps = mutableListOf<Long>()
        val (client, _) = newClient(backend, sleeps = sleeps)
        val ownedOpts = SnapshotRemoteStore.UploadOptions(skipInitialExistsCheck = true, ownedUnreferencedTarget = true)

        // Case 1: Mid-upload disconnect leaves a truncated file AND backend list-cache lags 1 PROPFIND after DELETE
        val part1 = tempFile("part.aaa", "0123456789abcdef")
        val putAttempts1 = AtomicInteger(0)
        val staleProbesAfterDelete = AtomicInteger(1)
        var deletedOnce = false
        backend.customHandler = { rec, body ->
            when {
                rec.method == "PUT" && rec.path == "$dir/part.aaa" && putAttempts1.incrementAndGet() == 1 -> {
                    // Persist truncated 4 bytes and drop TCP
                    backend.files[rec.path] = body.copyOf(4)
                    throw SocketException("Connection timed out")
                }
                rec.method == "DELETE" && rec.path == "$dir/part.aaa" -> {
                    deletedOnce = true
                    backend.files.remove(rec.path)
                    backend.response(Request.Builder().url("http://127.0.0.1:5244/dav/${rec.path}").build(), 204)
                }
                rec.method == "PROPFIND" && rec.path == "$dir/part.aaa" && deletedOnce && staleProbesAfterDelete.getAndDecrement() > 0 -> {
                    // Simulate backend cache lag returning stale 4-byte entry once before 404
                    backend.response(
                        Request.Builder().url("http://127.0.0.1:5244/dav/${rec.path}").build(),
                        207,
                        """<?xml version="1.0"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>/dav/${rec.path}</d:href><d:propstat><d:prop><d:resourcetype/><d:getcontentlength>4</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>""",
                    )
                }
                else -> null
            }
        }
        client.uploadNewFileStrict(part1, dir, ownedOpts)
        assertEquals(2, putAttempts1.get())
        assertTrue(deletedOnce)
        assertArrayEquals("0123456789abcdef".toByteArray(), backend.files["$dir/part.aaa"])

        // Case 2: Disconnect leaves 0-byte file -> deleted and retried cleanly
        val part2 = tempFile("part.aab", "non-empty-volume")
        val putAttempts2 = AtomicInteger(0)
        backend.customHandler = { rec, _ ->
            if (rec.method == "PUT" && rec.path == "$dir/part.aab" && putAttempts2.incrementAndGet() == 1) {
                backend.files[rec.path] = ByteArray(0)
                throw EOFException("unexpected end of stream")
            } else null
        }
        client.uploadNewFileStrict(part2, dir, ownedOpts)
        assertEquals(2, putAttempts2.get())
        assertArrayEquals("non-empty-volume".toByteArray(), backend.files["$dir/part.aab"])

        // Case 3: Server persists FULL file then drops connection before 201 -> accepted without delete or second PUT
        val part3 = tempFile("part.aac", "complete-bytes-lost-ack")
        val putAttempts3 = AtomicInteger(0)
        backend.requests.clear()
        backend.customHandler = { rec, body ->
            if (rec.method == "PUT" && rec.path == "$dir/part.aac" && putAttempts3.incrementAndGet() == 1) {
                backend.files[rec.path] = body
                throw EOFException("lost response after full persist")
            } else null
        }
        client.uploadNewFileStrict(part3, dir, ownedOpts)
        assertEquals(1, putAttempts3.get())
        assertEquals(0, backend.requests.count { it.method == "DELETE" })
        assertArrayEquals("complete-bytes-lost-ack".toByteArray(), backend.files["$dir/part.aac"])

        // Case 4: Unowned target with partial left on disconnect -> MUST NOT delete!
        val part4 = tempFile("part.aad", "unowned-file-data")
        val unownedOpts = SnapshotRemoteStore.UploadOptions(skipInitialExistsCheck = false, ownedUnreferencedTarget = false)
        backend.requests.clear()
        backend.customHandler = { rec, body ->
            if (rec.method == "PUT" && rec.path == "$dir/part.aad") {
                backend.files[rec.path] = body.copyOf(3)
                throw SocketException("drop")
            } else null
        }
        assertThrows(IOException::class.java) {
            client.uploadNewFileStrict(part4, dir, unownedOpts)
        }
        assertEquals("Unowned partial must NEVER be deleted", 0, backend.requests.count { it.method == "DELETE" })
        assertEquals(3, backend.files["$dir/part.aad"]?.size)

        // Case 5: Pre-existing remote file -> refused with ZERO deletion even if ownedUnreferencedTarget=true
        backend.files["$dir/part.aae"] = "preexisting-data".toByteArray()
        val part5 = tempFile("part.aae", "new-data")
        backend.requests.clear()
        backend.customHandler = null
        assertThrows(IOException::class.java) {
            client.uploadNewFileStrict(part5, dir, ownedOpts) // If-None-Match: * triggers 412 -> NON_RETRYABLE
        }
        assertEquals(0, backend.requests.count { it.method == "DELETE" })
        assertArrayEquals("preexisting-data".toByteArray(), backend.files["$dir/part.aae"])

        // Case 6: HTTP 418 returned even after proxy persisted full-sized file:
        //  - With ownership proof: cleans owned file (never blindly accepts rejected bytes) and retries cleanly!
        //  - Without ownership proof: zero deletes and throws immediately!
        val part6 = tempFile("part.aaf", "full-body-rejected-418")
        val putAttempts6 = AtomicInteger(0)
        backend.requests.clear()
        backend.customHandler = { rec, body ->
            if (rec.method == "PUT" && rec.path == "$dir/part.aaf" && putAttempts6.incrementAndGet() == 1) {
                backend.files[rec.path] = body // proxy persisted full bytes then returned 418
                backend.response(Request.Builder().url("http://127.0.0.1:5244/dav/${rec.path}").build(), 418, "WAF after persist")
            } else null
        }
        client.uploadNewFileStrict(part6, dir, ownedOpts)
        assertEquals(2, putAttempts6.get())
        assertEquals(1, backend.requests.count { it.method == "DELETE" && it.path == "$dir/part.aaf" })
        assertArrayEquals("full-body-rejected-418".toByteArray(), backend.files["$dir/part.aaf"])

        val part7 = tempFile("part.aag", "unowned-full-418")
        backend.requests.clear()
        backend.customHandler = { rec, body ->
            if (rec.method == "PUT" && rec.path == "$dir/part.aag") {
                backend.files[rec.path] = body
                backend.response(Request.Builder().url("http://127.0.0.1:5244/dav/${rec.path}").build(), 418, "WAF")
            } else null
        }
        assertThrows(IOException::class.java) {
            client.uploadNewFileStrict(part7, dir, unownedOpts)
        }
        assertEquals("Unowned full-size after 418 must suffer ZERO deletion", 0, backend.requests.count { it.method == "DELETE" })

        // Case 7: HTTP 418 after full-size persist on EVERY attempt (retries exhausted):
        //  - With ownership proof: cleans owned full-size file even on final exhausted attempt so no orphan blocks future backups!
        val part8 = tempFile("part.aah", "exhausted-418-full-body")
        backend.requests.clear()
        backend.customHandler = { rec, body ->
            if (rec.method == "PUT" && rec.path == "$dir/part.aah") {
                backend.files[rec.path] = body
                backend.response(Request.Builder().url("http://127.0.0.1:5244/dav/${rec.path}").build(), 418, "WAF exhausted")
            } else null
        }
        assertThrows(WebDavHttpException::class.java) {
            client.uploadNewFileStrict(part8, dir, ownedOpts)
        }
        assertTrue(
            "Exhausted 418 with ownership proof must clean up owned full-size file",
            backend.files["$dir/part.aah"] == null,
        )
        assertTrue(backend.requests.count { it.method == "DELETE" && it.path == "$dir/part.aah" } >= 1)

        // Case 8: HTTP 500 after full-size persist on EVERY attempt (retries exhausted):
        //  - With ownership proof: cleans owned full-size file even on final exhausted attempt!
        val part9 = tempFile("part.aai", "exhausted-500-full-body")
        backend.requests.clear()
        backend.customHandler = { rec, body ->
            if (rec.method == "PUT" && rec.path == "$dir/part.aai") {
                backend.files[rec.path] = body
                backend.response(Request.Builder().url("http://127.0.0.1:5244/dav/${rec.path}").build(), 500, "Server Error exhausted")
            } else null
        }
        assertThrows(WebDavHttpException::class.java) {
            client.uploadNewFileStrict(part9, dir, ownedOpts)
        }
        assertTrue(
            "Exhausted 500 with ownership proof must clean up owned full-size file",
            backend.files["$dir/part.aai"] == null,
        )
        assertTrue(backend.requests.count { it.method == "DELETE" && it.path == "$dir/part.aai" } >= 1)
    }

    @Test
    fun okHttpDoesNotSilentlyRetryOneShotUploadBodyOnConnectionDrop() {
        val file = tempFile("oneshot.bin", "a".repeat(32 * 1024))
        assertTrue(CountingFileRequestBody(file, null) { _, _ -> }.isOneShot())

        val putConnections = AtomicInteger(0)
        val server = ServerSocket(0, 10, InetAddress.getByName("127.0.0.1"))
        val worker = Thread {
            while (!server.isClosed) {
                try {
                    val socket = server.accept()
                    socket.use { s ->
                        s.soTimeout = 3000
                        val input = s.getInputStream().buffered()
                        val reqLine = readLine(input)
                        val headers = mutableMapOf<String, String>()
                        while (true) {
                            val line = readLine(input)
                            if (line.isEmpty()) break
                            headers[line.substringBefore(':').lowercase()] = line.substringAfter(':').trim()
                        }
                        if (reqLine.startsWith("PUT ")) {
                            putConnections.incrementAndGet()
                            // Abruptly close socket without responding -> OkHttp must NOT silently retry!
                            return@use
                        }
                        // PROPFIND returns 404 (not found)
                        val resp = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        s.getOutputStream().write(resp.toByteArray())
                        s.getOutputStream().flush()
                    }
                } catch (_: Throwable) {
                    if (server.isClosed) break
                }
            }
        }.apply { isDaemon = true; start() }

        try {
            val policy = WebDavRetryPolicy(
                transientDelaysMs = longArrayOf(), // 0 outer retries: proves OkHttp does not add an invisible retry!
                jitterUnitRandom = { 0.0 },
                sleeper = {},
            )
            val entity = CloudEntity(
                name = "sock",
                type = CloudType.WEBDAV,
                host = "http://127.0.0.1:${server.localPort}/dav",
                user = "u",
                pass = "p",
                remote = "backup",
                extra = "{}",
                activated = true,
            )
            val client = WebDAVClientImpl(
                entity = entity,
                extra = WebDAVExtra(insecure = false),
                retryPolicy = policy,
                uploadPacer = UploadPacer(sleeper = {}),
                logger = {},
                partialConfirmDelaysMs = longArrayOf(),
                sizeCheckDelaysMs = longArrayOf(),
            )
            client.connectForTest(OkHttpClient())
            // Pre-warm dir cache so only PUT hits the socket
            val dir = "obj"
            val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
            field.isAccessible = true
            @Suppress("UNCHECKED_CAST")
            (field.get(client) as MutableSet<String>).add(dir)

            assertThrows(IOException::class.java) {
                client.uploadNewFileStrict(
                    file,
                    dir,
                    SnapshotRemoteStore.UploadOptions(skipInitialExistsCheck = true, ownedUnreferencedTarget = true),
                )
            }
            assertEquals("OkHttp must issue exactly 1 PUT with 0 silent retries", 1, putConnections.get())
        } finally {
            server.close()
            worker.join(2000)
        }
    }

    private fun readLine(input: InputStream): String {
        val buf = ByteArrayOutputStream()
        while (true) {
            val b = input.read()
            if (b < 0) break
            if (b == '\n'.code) return buf.toString(Charsets.UTF_8.name()).trimEnd('\r')
            buf.write(b)
        }
        return buf.toString(Charsets.UTF_8.name()).trimEnd('\r')
    }
}
