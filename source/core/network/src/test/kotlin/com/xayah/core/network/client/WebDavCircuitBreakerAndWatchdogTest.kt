package com.xayah.core.network.client

import com.xayah.core.model.CloudType
import com.xayah.core.model.database.CloudEntity
import com.xayah.core.model.database.WebDAVExtra
import com.xayah.core.network.io.UploadStallException
import com.xayah.core.network.io.UploadStallWatchdog
import com.xayah.core.util.SnapshotRemoteStore
import com.xayah.core.util.UploadPacer
import com.xayah.core.util.UploadRepeatedStallException
import okio.ForwardingSink
import okio.buffer
import okhttp3.Interceptor
import okhttp3.OkHttpClient
import okhttp3.Protocol
import okhttp3.Request
import okhttp3.Response
import okhttp3.ResponseBody.Companion.toResponseBody
import okio.Buffer
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File
import java.io.IOException
import java.net.InetAddress
import java.net.ServerSocket
import java.nio.file.Files
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference

class WebDavCircuitBreakerAndWatchdogTest {

    @Test
    fun circuitBreakerTripsCooldownsProbesAndRecovers() {
        val nowMs = AtomicLong(1_000_000L)
        val sleeps = mutableListOf<Long>()
        val breaker = WebDavCircuitBreaker(
            tripThreshold = 3,
            cooldownScheduleMs = longArrayOf(300_000L, 600_000L),
            maxCooldownCycles = 2,
            clockMs = { nowMs.get() },
            sleeper = { ms ->
                sleeps += ms
                nowMs.addAndGet(ms)
            },
        )

        assertFalse(breaker.onRateLimitHit(418))
        assertFalse(breaker.onRateLimitHit(418))
        assertTrue(breaker.onRateLimitHit(418))
        assertEquals(WebDavCircuitBreaker.State.OPEN, breaker.snapshot().state)

        // Probe fails on cycle 1 (triggers 2nd cooldown 600s), succeeds on cycle 2 -> CLOSED
        val probeCalls = AtomicInteger(0)
        breaker.beforeDataUpload(
            probe = {
                if (probeCalls.incrementAndGet() == 1) {
                    throw WebDavHttpException("PROPFIND-probe", "dir", 418, "still blocked")
                }
            },
        )
        assertEquals(2, probeCalls.get())
        assertEquals(listOf(300_000L, 600_000L), sleeps)
        assertEquals(WebDavCircuitBreaker.State.CLOSED, breaker.snapshot().state)
        assertEquals(0, breaker.snapshot().cooldownCyclesCompleted)
    }

    @Test
    fun circuitBreakerThrowsNonRetryablePauseExceptionAfterMaxFailedProbeCycles() {
        val nowMs = AtomicLong(5_000_000L)
        val sleeps = mutableListOf<Long>()
        val breaker = WebDavCircuitBreaker(
            tripThreshold = 2,
            cooldownScheduleMs = longArrayOf(120_000L, 240_000L),
            maxCooldownCycles = 2,
            clockMs = { nowMs.get() },
            sleeper = { ms ->
                sleeps += ms
                nowMs.addAndGet(ms)
            },
        )

        breaker.onLongTimeoutOrStallHit()
        assertTrue(breaker.onLongTimeoutOrStallHit())

        val ex = assertThrows(WebDavCircuitOpenException::class.java) {
            breaker.beforeDataUpload(
                probe = { throw WebDavHttpException("PROPFIND-probe", "dir", 418, "WAF active") },
            )
        }
        assertEquals(listOf(120_000L, 240_000L), sleeps)
        // Must be classified as NON_RETRYABLE so upper layers stop hammering WAF and keep R2 checkpoint
        val policy = WebDavRetryPolicy(sleeper = {})
        assertEquals(WebDavRetryPolicy.RetryCategory.NON_RETRYABLE, policy.classify(ex))
    }

    @Test
    fun webDavClientTripsCircuitBreakerOnRepeated418AndRecoversViaLightweightProbe() {
        val dir = "backup/objects/obj_b2"
        val files = linkedMapOf<String, ByteArray>()
        val putHits = AtomicInteger(0)
        val probeHits = AtomicInteger(0)
        val nowMs = AtomicLong(10_000L)
        val sleeps = mutableListOf<Long>()

        val interceptor = Interceptor { chain ->
            val req = chain.request()
            val rel = req.url.encodedPath.removePrefix("/dav").trim('/')
            val body = req.body?.let { Buffer().also(it::writeTo).readByteArray() } ?: byteArrayOf()
            when (req.method) {
                "PUT" -> {
                    val n = putHits.incrementAndGet()
                    if (n <= 3) {
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                            .code(418).message("WAF").body("blocked".toResponseBody()).build()
                    } else {
                        files[rel] = body
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                            .code(201).message("Created").body(ByteArray(0).toResponseBody()).build()
                    }
                }
                "PROPFIND" -> {
                    if (rel == dir) {
                        // Circuit breaker HALF_OPEN lightweight probe on target dir
                        probeHits.incrementAndGet()
                        val xml = """<?xml version="1.0"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>/dav/$dir/</d:href><d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                            .code(207).message("Multi-Status").body(xml.toResponseBody()).build()
                    } else {
                        val stored = files[rel]
                        if (stored == null) {
                            Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                                .code(404).message("Not Found").body(ByteArray(0).toResponseBody()).build()
                        } else {
                            val xml = """<?xml version="1.0"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>/dav/$rel</d:href><d:propstat><d:prop><d:resourcetype/><d:getcontentlength>${stored.size}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                            Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                                .code(207).message("Multi-Status").body(xml.toResponseBody()).build()
                        }
                    }
                }
                else -> Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                    .code(405).message("Method Not Allowed").body(ByteArray(0).toResponseBody()).build()
            }
        }

        val entity = CloudEntity("test", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
        val breaker = WebDavCircuitBreaker(
            tripThreshold = 3,
            cooldownScheduleMs = longArrayOf(300_000L),
            maxCooldownCycles = 2,
            clockMs = { nowMs.get() },
            sleeper = { ms -> sleeps += ms; nowMs.addAndGet(ms) },
        )
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = WebDavRetryPolicy(jitterUnitRandom = { 0.0 }, sleeper = { sleeps += it }),
            uploadPacer = UploadPacer(sleeper = {}),
            logger = {},
            partialConfirmDelaysMs = longArrayOf(),
            sizeCheckDelaysMs = longArrayOf(),
            circuitBreaker = breaker,
        )
        client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())

        // Pre-warm dir cache
        client.mkdirsStrict(dir)
        probeHits.set(0)

        val tmp = File(Files.createTempDirectory("b2-test").toFile().apply { deleteOnExit() }, "part.aaa").apply {
            writeText("payload-after-circuit-recovery")
            deleteOnExit()
        }
        client.uploadNewFileStrict(
            tmp,
            dir,
            SnapshotRemoteStore.UploadOptions(skipInitialExistsCheck = true, ownedUnreferencedTarget = true),
        )

        assertEquals(4, putHits.get())
        assertEquals("Expected 1 lightweight PROPFIND probe after circuit cooldown", 1, probeHits.get())
        assertTrue("Expected 300s circuit cooldown sleep in $sleeps", sleeps.contains(300_000L))
        assertEquals(WebDavCircuitBreaker.State.CLOSED, breaker.snapshot().state)
    }

    @Test
    fun stallWatchdogTripsOnLowSpeedWindowAndNeverFiresAfterStop() {
        val tripped = AtomicBoolean(false)
        val watchdog = UploadStallWatchdog(
            windowMs = 90_000L,
            minBytesPerSec = 32L * 1024L,
            onTrip = { tripped.set(true) },
        )

        // Healthy transfer: 100 KiB/s across 120s -> must NOT trip
        var t = 1_000_000L
        var bytes = 0L
        watchdog.evaluate(t, bytes)
        repeat(24) {
            t += 5_000L
            bytes += 500L * 1024L // 100 KiB/s
            assertFalse(watchdog.evaluate(t, bytes))
        }
        assertFalse(tripped.get())

        // Drop into 10 KiB/s tarpit (< 32 KiB/s floor) for 95 seconds -> MUST trip!
        var trippedDuringTarpit = false
        repeat(20) {
            t += 5_000L
            bytes += 50L * 1024L // 10 KiB/s
            if (watchdog.evaluate(t, bytes)) {
                trippedDuringTarpit = true
            }
        }
        assertTrue("Watchdog should trip during prolonged <32 KiB/s stall", trippedDuringTarpit)
        assertTrue(tripped.get())
        assertTrue(watchdog.tripReason?.contains("stalled") == true)

        // Verify stop() disarms background monitoring so readTimeout waiting is never killed
        val readWaitTripped = AtomicBoolean(false)
        val readWatchdog = UploadStallWatchdog(
            windowMs = 150L,
            checkIntervalMs = 50L,
            minBytesPerSec = 32L * 1024L,
            onTrip = { readWaitTripped.set(true) },
        )
        readWatchdog.start { 1024L }
        readWatchdog.stop() // Disarmed immediately after writeTo finishes
        Thread.sleep(300L)
        assertFalse("Stopped watchdog must never fire during readTimeout phase", readWaitTripped.get())
    }

    @Test
    fun stallWatchdogRespectsActiveRateLimiterFloor() {
        var activeLimit = 64L * 1024L // 64 KiB/s -> watchdog floor drops to 16 KiB/s
        val watchdog = UploadStallWatchdog(
            windowMs = 90_000L,
            minBytesPerSec = 32L * 1024L,
            activeRateLimitProvider = { activeLimit },
        )
        assertEquals(16L * 1024L, watchdog.effectiveMinBytesPerSec())
        activeLimit = 0L
        assertEquals(32L * 1024L, watchdog.effectiveMinBytesPerSec())
    }

    @Test
    fun stallWatchdogCancelsStalledSocketWriteAndTriggersRetryRecovery() {
        val file = File(Files.createTempDirectory("o2-socket").toFile().apply { deleteOnExit() }, "slow.bin").apply {
            // 1 MiB payload; on attempt 1 we simulate slow writeTo trickle via UploadPacer/rateLimiter
            // so writeTo stays active past the watchdog window regardless of OS loopback socket buffer size.
            writeBytes(ByteArray(1024 * 1024) { (it % 251).toByte() })
            deleteOnExit()
        }
        val putAttempts = AtomicInteger(0)
        val server = ServerSocket(0, 10, InetAddress.getByName("127.0.0.1"))
        val worker = Thread {
            while (!server.isClosed) {
                try {
                    val socket = server.accept()
                    Thread {
                        socket.use { s ->
                            s.soTimeout = 5000
                            val input = s.getInputStream().buffered()
                            val reqLine = readLine(input)
                            val headers = mutableMapOf<String, String>()
                            while (true) {
                                val line = readLine(input)
                                if (line.isEmpty()) break
                                headers[line.substringBefore(':').lowercase()] = line.substringAfter(':').trim()
                            }
                            val contentLen = headers["content-length"]?.toIntOrNull() ?: 0
                            when {
                                reqLine.startsWith("PUT ") -> {
                                    val attempt = putAttempts.incrementAndGet()
                                    if (attempt == 1) {
                                        // Slowly drain until client watchdog cancels the call
                                        val buf = ByteArray(4096)
                                        var rem = contentLen
                                        while (rem > 0) {
                                            val r = input.read(buf, 0, minOf(buf.size, rem))
                                            if (r < 0) break
                                            rem -= r
                                        }
                                        return@use
                                    }
                                    var rem = contentLen
                                    val buf = ByteArray(16 * 1024)
                                    while (rem > 0) {
                                        val r = input.read(buf, 0, minOf(buf.size, rem))
                                        if (r < 0) break
                                        rem -= r
                                    }
                                    val resp = "HTTP/1.1 201 Created\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                                    s.getOutputStream().write(resp.toByteArray())
                                    s.getOutputStream().flush()
                                }
                                reqLine.startsWith("PROPFIND ") -> {
                                    if (contentLen > 0) input.readNBytes(contentLen)
                                    if (putAttempts.get() < 2) {
                                        val resp = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                                        s.getOutputStream().write(resp.toByteArray())
                                    } else {
                                        val xml = """<?xml version="1.0"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>/dav/obj/slow.bin</d:href><d:propstat><d:prop><d:resourcetype/><d:getcontentlength>${file.length()}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                                        val bytes = xml.toByteArray()
                                        val resp = "HTTP/1.1 207 Multi-Status\r\nContent-Length: ${bytes.size}\r\nConnection: close\r\n\r\n"
                                        s.getOutputStream().write(resp.toByteArray())
                                        s.getOutputStream().write(bytes)
                                    }
                                    s.getOutputStream().flush()
                                }
                            }
                        }
                    }.apply { isDaemon = true; start() }
                } catch (_: Throwable) {
                    if (server.isClosed) break
                }
            }
        }.apply { isDaemon = true; start() }

        try {
            val stallTriggered = AtomicBoolean(false)
            val virtualNanos = AtomicLong(System.nanoTime())
            val entity = CloudEntity("o2", CloudType.WEBDAV, "http://127.0.0.1:${server.localPort}/dav", "u", "p", "backup", "{}", true)
            // On attempt 1, sleep up to 100ms per token deficit so writeTo stays open past the 200ms watchdog window;
            // once stallTriggered fires, advance virtualNanos immediately so attempt 2 uploads at full speed.
            val pacer = UploadPacer(
                minRateLimitBytesPerSec = 128 * 1024L,
                nanoClock = { virtualNanos.get() },
                sleeper = { ms ->
                    if (!stallTriggered.get()) {
                        Thread.sleep(minOf(ms, 80L))
                    }
                    virtualNanos.addAndGet(ms * 1_000_000L)
                },
            )
            repeat(5) { pacer.onRateLimitSignal(418) }

            val client = WebDAVClientImpl(
                entity = entity,
                extra = WebDAVExtra(insecure = false),
                retryPolicy = WebDavRetryPolicy(jitterUnitRandom = { 0.0 }, sleeper = {}),
                uploadPacer = pacer,
                logger = {},
                partialConfirmDelaysMs = longArrayOf(),
                sizeCheckDelaysMs = longArrayOf(),
                stallWatchdogFactory = { onTrip ->
                    UploadStallWatchdog(
                        windowMs = 200L,
                        checkIntervalMs = 40L,
                        minBytesPerSec = 50_000_000L, // high threshold in test so throttled writeTo trips in ~250ms
                        onTrip = {
                            stallTriggered.set(true)
                            onTrip()
                        },
                    )
                },
            )
            client.connectForTest(OkHttpClient())
            val dir = "obj"
            val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
            field.isAccessible = true
            @Suppress("UNCHECKED_CAST")
            (field.get(client) as MutableSet<String>).add(dir)

            assertEquals(
                WebDavRetryPolicy.RetryCategory.TRANSIENT_SERVER_OR_IO,
                WebDavRetryPolicy(sleeper = {}).classify(UploadStallException("stalled")),
            )

            client.uploadNewFileStrict(
                file,
                dir,
                SnapshotRemoteStore.UploadOptions(skipInitialExistsCheck = true, ownedUnreferencedTarget = true),
            )
            assertTrue("Stall watchdog should have tripped on attempt 1", stallTriggered.get())
            assertEquals("Attempt 2 should succeed after stall cancel", 2, putAttempts.get())
        } finally {
            server.close()
            worker.join(2000)
        }
    }

    @Test
    fun webDavUploadDoesNotCancelDuringServerReadPhaseEvenIfWatchdogTripsLate() {
        val files = ConcurrentHashMap<String, ByteArray>()
        val putHits = AtomicInteger(0)
        val capturedOnTrip = AtomicReference<(() -> Unit)?>(null)
        val createdWatchdog = AtomicReference<UploadStallWatchdog?>(null)
        val watchdogStoppedBeforeLateTrip = AtomicBoolean(false)
        val lateEvaluateTripped = AtomicBoolean(false)
        val server = ServerSocket(0, 10, InetAddress.getByName("127.0.0.1"))
        val worker = Thread {
            while (!server.isClosed) {
                try {
                    val socket = server.accept()
                    Thread {
                        socket.use { s ->
                            s.soTimeout = 5000
                            val input = s.getInputStream().buffered()
                            val reqLine = readLine(input)
                            val headers = mutableMapOf<String, String>()
                            while (true) {
                                val line = readLine(input)
                                if (line.isEmpty()) break
                                headers[line.substringBefore(':').lowercase()] = line.substringAfter(':').trim()
                            }
                            val contentLen = headers["content-length"]?.toIntOrNull() ?: 0
                            when {
                                reqLine.startsWith("PUT ") -> {
                                    putHits.incrementAndGet()
                                    val body = if (contentLen > 0) input.readNBytes(contentLen) else ByteArray(0)
                                    // Wait until client writeTo has finished and stopped the watchdog.
                                    val deadline = System.currentTimeMillis() + 2_000L
                                    while (createdWatchdog.get()?.isRunning == true && System.currentTimeMillis() < deadline) {
                                        Thread.sleep(5L)
                                    }
                                    watchdogStoppedBeforeLateTrip.set(createdWatchdog.get()?.isRunning == false)
                                    Thread.sleep(20L)
                                    // Simulate both a late watchdog evaluation and a late onTrip callback
                                    // arriving while the server is committing storage before sending HTTP 201.
                                    if (createdWatchdog.get()?.evaluate(System.currentTimeMillis() + 120_000L, 0L) == true) {
                                        lateEvaluateTripped.set(true)
                                    }
                                    capturedOnTrip.get()?.invoke()
                                    Thread.sleep(40L)
                                    files["obj/fast.bin"] = body
                                    val resp = "HTTP/1.1 201 Created\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                                    s.getOutputStream().write(resp.toByteArray())
                                    s.getOutputStream().flush()
                                }
                                reqLine.startsWith("PROPFIND ") -> {
                                    if (contentLen > 0) input.readNBytes(contentLen)
                                    val stored = files["obj/fast.bin"]
                                    if (stored == null) {
                                        val resp = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                                        s.getOutputStream().write(resp.toByteArray())
                                    } else {
                                        val xml = """<?xml version="1.0"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>/dav/obj/fast.bin</d:href><d:propstat><d:prop><d:resourcetype/><d:getcontentlength>${stored.size}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                                        val bytes = xml.toByteArray()
                                        val resp = "HTTP/1.1 207 Multi-Status\r\nContent-Length: ${bytes.size}\r\nConnection: close\r\n\r\n"
                                        s.getOutputStream().write(resp.toByteArray())
                                        s.getOutputStream().write(bytes)
                                    }
                                    s.getOutputStream().flush()
                                }
                            }
                        }
                    }.apply { isDaemon = true; start() }
                } catch (_: Throwable) {
                    if (server.isClosed) break
                }
            }
        }.apply { isDaemon = true; start() }

        try {
            val file = File(Files.createTempDirectory("o2-late-trip").toFile().apply { deleteOnExit() }, "fast.bin").apply {
                writeText("payload-finished-before-read-wait")
                deleteOnExit()
            }
            val entity = CloudEntity("o2", CloudType.WEBDAV, "http://127.0.0.1:${server.localPort}/dav", "u", "p", "backup", "{}", true)
            val client = WebDAVClientImpl(
                entity = entity,
                extra = WebDAVExtra(insecure = false),
                retryPolicy = WebDavRetryPolicy(jitterUnitRandom = { 0.0 }, sleeper = {}),
                uploadPacer = UploadPacer(sleeper = {}),
                logger = {},
                partialConfirmDelaysMs = longArrayOf(),
                sizeCheckDelaysMs = longArrayOf(),
                stallWatchdogFactory = { onTrip ->
                    capturedOnTrip.set(onTrip)
                    UploadStallWatchdog(
                        windowMs = 60_000L,
                        checkIntervalMs = 5_000L,
                        onTrip = onTrip,
                    ).also { createdWatchdog.set(it) }
                },
            )
            client.connectForTest(OkHttpClient())
            val knownDir = "obj"
            val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
            field.isAccessible = true
            @Suppress("UNCHECKED_CAST")
            (field.get(client) as MutableSet<String>).add(knownDir)

            client.uploadNewFileStrict(
                file,
                knownDir,
                SnapshotRemoteStore.UploadOptions(skipInitialExistsCheck = true, ownedUnreferencedTarget = true),
            )
            assertTrue("Watchdog should have stopped before server read phase", watchdogStoppedBeforeLateTrip.get())
            assertFalse("Stopped watchdog must not trip on late evaluate()", lateEvaluateTripped.get())
            assertEquals("Late onTrip after writeTo end must not cancel or trigger retry", 1, putHits.get())
        } finally {
            server.close()
            worker.join(2000)
        }
    }

    @Test
    fun webDavUploadPreservesHttpErrorWhenLateOnTripFiresDuringReadPhase() {
        val putHits = AtomicInteger(0)
        val capturedOnTrip = AtomicReference<(() -> Unit)?>(null)
        val createdWatchdog = AtomicReference<UploadStallWatchdog?>(null)

        val interceptor = Interceptor { chain ->
            val req = chain.request()
            if (req.method == "PUT") {
                putHits.incrementAndGet()
                // Run CountingFileRequestBody.writeTo completely (triggering onWriteStart and onWriteEnd).
                req.body?.writeTo(Buffer())
                // Simulate late watchdog evaluation and late onTrip arriving before server responds with HTTP 403.
                assertFalse(
                    "Watchdog stopped by onWriteEnd must not trip on late evaluate()",
                    createdWatchdog.get()!!.evaluate(System.currentTimeMillis() + 120_000L, 0L),
                )
                capturedOnTrip.get()?.invoke()
                assertFalse("Late onTrip after writeTo must not cancel call", chain.call().isCanceled())
                Response.Builder()
                    .request(req)
                    .protocol(Protocol.HTTP_1_1)
                    .code(403)
                    .message("Forbidden")
                    .body("forbidden".toResponseBody())
                    .build()
            } else {
                Response.Builder()
                    .request(req)
                    .protocol(Protocol.HTTP_1_1)
                    .code(405)
                    .message("Method Not Allowed")
                    .body(ByteArray(0).toResponseBody())
                    .build()
            }
        }

        val file = File(Files.createTempDirectory("o2-late-403").toFile().apply { deleteOnExit() }, "denied.bin").apply {
            writeText("payload-for-403")
            deleteOnExit()
        }
        val entity = CloudEntity("o2", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = WebDavRetryPolicy(jitterUnitRandom = { 0.0 }, sleeper = {}),
            uploadPacer = UploadPacer(sleeper = {}),
            logger = {},
            partialConfirmDelaysMs = longArrayOf(),
            sizeCheckDelaysMs = longArrayOf(),
            stallWatchdogFactory = { onTrip ->
                capturedOnTrip.set(onTrip)
                UploadStallWatchdog(
                    windowMs = 60_000L,
                    checkIntervalMs = 5_000L,
                    onTrip = onTrip,
                ).also { createdWatchdog.set(it) }
            },
        )
        client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
        val knownDir = "obj"
        val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
        field.isAccessible = true
        @Suppress("UNCHECKED_CAST")
        (field.get(client) as MutableSet<String>).add(knownDir)

        val ex = assertThrows(WebDavHttpException::class.java) {
            client.uploadNewFileStrict(
                file,
                knownDir,
                SnapshotRemoteStore.UploadOptions(skipInitialExistsCheck = true, ownedUnreferencedTarget = true),
            )
        }
        assertEquals(403, ex.statusCode)
        assertEquals("Non-retryable 403 must not be retried or misclassified as stall", 1, putHits.get())
    }

    @Test
    fun putRetryLogsIncludeDiagnosticErrorCausePhaseElapsedAndRateLimit() {
        val dir = "backup/objects/obj_diag"
        val files = linkedMapOf<String, ByteArray>()
        val putHits = AtomicInteger(0)
        val logs = mutableListOf<String>()
        val statuses = mutableListOf<String>()

        val interceptor = Interceptor { chain ->
            val req = chain.request()
            val rel = req.url.encodedPath.removePrefix("/dav").trim('/')
            when (req.method) {
                "PUT" -> {
                    val n = putHits.incrementAndGet()
                    if (n == 1) {
                        // Simulate OkHttp callTimeout (InterruptedIOException("timeout")) after partial write
                        val partialBuf = Buffer()
                        val failingSink = object : ForwardingSink(partialBuf) {
                            var seen = 0L
                            override fun write(source: Buffer, byteCount: Long) {
                                val take = minOf(byteCount, 8L * 1024L)
                                super.write(source, take)
                                seen += take
                                if (seen >= 8L * 1024L) {
                                    throw java.io.InterruptedIOException("timeout").apply {
                                        initCause(java.net.SocketTimeoutException("write timed out"))
                                    }
                                }
                            }
                        }.buffer()
                        req.body?.writeTo(failingSink)
                        error("unreachable")
                    } else {
                        val body = req.body?.let { Buffer().also(it::writeTo).readByteArray() } ?: byteArrayOf()
                        files[rel] = body
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                            .code(201).message("Created").body(ByteArray(0).toResponseBody()).build()
                    }
                }
                "PROPFIND" -> {
                    val stored = files[rel]
                    if (stored == null) {
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                            .code(404).message("Not Found").body(ByteArray(0).toResponseBody()).build()
                    } else {
                        val xml = """<?xml version="1.0"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>/dav/$rel</d:href><d:propstat><d:prop><d:resourcetype/><d:getcontentlength>${stored.size}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                            .code(207).message("Multi-Status").body(xml.toResponseBody()).build()
                    }
                }
                else -> Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                    .code(405).message("Method Not Allowed").body(ByteArray(0).toResponseBody()).build()
            }
        }

        val entity = CloudEntity("diag", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
        val pacer = UploadPacer(sleeper = {})
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = WebDavRetryPolicy(jitterUnitRandom = { 0.0 }, sleeper = {}),
            uploadPacer = pacer,
            logger = { logs += it },
            partialConfirmDelaysMs = longArrayOf(),
            sizeCheckDelaysMs = longArrayOf(),
            circuitBreaker = WebDavCircuitBreaker(sleeper = {}),
        )
        client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
        val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
        field.isAccessible = true
        @Suppress("UNCHECKED_CAST")
        (field.get(client) as MutableSet<String>).add(dir)

        val tmp = File(Files.createTempDirectory("diag-test").toFile().apply { deleteOnExit() }, "part.aai").apply {
            writeBytes(ByteArray(32 * 1024) { 7 })
            deleteOnExit()
        }
        client.uploadNewFileStrict(
            tmp,
            dir,
            SnapshotRemoteStore.UploadOptions(
                skipInitialExistsCheck = true,
                ownedUnreferencedTarget = true,
                onStatus = { statuses += it },
            ),
        )

        assertEquals(2, putHits.get())
        // First stall immediately throttled pacer (did not wait for 2nd failure!)
        assertTrue("First callTimeout stall must immediately throttle pacer", pacer.currentRateLimitBytesPerSec() > 0L)
        val retryLog = logs.firstOrNull { it.contains("PUT transient retry") }
        assertTrue("Expected PUT transient retry log, got $logs", retryLog != null)
        assertTrue("Retry log must include elapsedMs: $retryLog", retryLog!!.contains("elapsedMs="))
        assertTrue("Retry log must include phase=writeTo: $retryLog", retryLog.contains("phase=writeTo"))
        assertTrue("Retry log must include error class: $retryLog", retryLog.contains("error=InterruptedIOException(timeout)"))
        assertTrue("Retry log must include root cause: $retryLog", retryLog.contains("cause=SocketTimeoutException(write timed out)"))
        assertTrue("Retry log must include nextRateLimitBps: $retryLog", retryLog.contains("nextRateLimitBps="))
        assertTrue("Status callback should mirror diagnostic retry log", statuses.any { it.contains("error=InterruptedIOException") })
    }

    @Test
    fun repeatedSameOffsetMidStreamStallAbortsEarlyCleansPartialAndSkipsCircuitCooldown() {
        val dir = "backup/objects/obj_repeat"
        val files = linkedMapOf<String, ByteArray>()
        val putHits = AtomicInteger(0)
        val deleteHits = AtomicInteger(0)
        val circuitSleeps = mutableListOf<Long>()
        val logs = mutableListOf<String>()
        val payloadBytes = ByteArray(1024 * 1024) { (it % 251).toByte() } // 1 MiB (4 × 256 KiB chunks)
        val stallCutoff = 512L * 1024L // stalls after 2 × 256 KiB = 512 KiB written

        val interceptor = Interceptor { chain ->
            val req = chain.request()
            val rel = req.url.encodedPath.removePrefix("/dav").trim('/')
            when (req.method) {
                "PUT" -> {
                    putHits.incrementAndGet()
                    // Write first 512 KiB cleanly, then fail on the 3rd 256 KiB chunk (simulating deterministic wall)
                    val sink = object : ForwardingSink(Buffer()) {
                        var total = 0L
                        override fun write(source: Buffer, byteCount: Long) {
                            if (total >= stallCutoff) {
                                // Leave a partial file on server on attempt 2 to verify cleanup
                                if (putHits.get() == 2) {
                                    files[rel] = ByteArray(1234)
                                }
                                throw java.net.SocketTimeoutException("simulated server zero-window stall")
                            }
                            super.write(source, byteCount)
                            total += byteCount
                        }
                    }.buffer()
                    req.body?.writeTo(sink)
                    error("unreachable")
                }
                "DELETE" -> {
                    deleteHits.incrementAndGet()
                    files.remove(rel)
                    Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                        .code(204).message("No Content").body(ByteArray(0).toResponseBody()).build()
                }
                "PROPFIND" -> {
                    val stored = files[rel]
                    if (stored == null) {
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                            .code(404).message("Not Found").body(ByteArray(0).toResponseBody()).build()
                    } else {
                        val xml = """<?xml version="1.0"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>/dav/$rel</d:href><d:propstat><d:prop><d:resourcetype/><d:getcontentlength>${stored.size}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                            .code(207).message("Multi-Status").body(xml.toResponseBody()).build()
                    }
                }
                else -> Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                    .code(405).message("Method Not Allowed").body(ByteArray(0).toResponseBody()).build()
            }
        }

        val entity = CloudEntity("repeat", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
        val pacer = UploadPacer(sleeper = {})
        val breaker = WebDavCircuitBreaker(
            tripThreshold = 2,
            cooldownScheduleMs = longArrayOf(300_000L),
            sleeper = { circuitSleeps += it },
        )
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = WebDavRetryPolicy(jitterUnitRandom = { 0.0 }, sleeper = {}),
            uploadPacer = pacer,
            logger = { logs += it },
            partialConfirmDelaysMs = longArrayOf(),
            sizeCheckDelaysMs = longArrayOf(),
            circuitBreaker = breaker,
        )
        client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
        val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
        field.isAccessible = true
        @Suppress("UNCHECKED_CAST")
        (field.get(client) as MutableSet<String>).add(dir)

        val tmp = File(Files.createTempDirectory("repeat-stall").toFile().apply { deleteOnExit() }, "user.tar.zst.part.aai").apply {
            writeBytes(payloadBytes)
            deleteOnExit()
        }
        val ex = assertThrows(UploadRepeatedStallException::class.java) {
            client.uploadNewFileStrict(
                tmp,
                dir,
                SnapshotRemoteStore.UploadOptions(
                    skipInitialExistsCheck = true,
                    ownedUnreferencedTarget = true,
                    abortOnRepeatedSameOffsetStall = true,
                    minMidStreamStallBytes = 64L * 1024L,
                    repeatedStallAbortThreshold = 2,
                ),
            )
        }

        assertEquals("Should abort after exactly 2 same-offset stalls instead of burning 5 retries", 2, putHits.get())
        assertEquals(stallCutoff, ex.stalledAtBytes)
        assertEquals(payloadBytes.size.toLong(), ex.expectedBytes)
        assertEquals(2, ex.repeatCount)
        assertEquals("Owned remote partial must be cleaned before throwing", 1, deleteHits.get())
        assertFalse("Remote partial must be absent after cleanup", "$dir/user.tar.zst.part.aai" in files)
        assertTrue("Must not enter 300s circuit cooldown when aborting for adaptive re-split", circuitSleeps.isEmpty())
        assertTrue("Pacer must be throttled after stall", pacer.currentRateLimitBytesPerSec() > 0L)
        assertTrue("Expected repeated stall abort log", logs.any { it.contains("PUT repeated same-offset stall abort") })
    }

    @Test
    fun zeroByteStallDoesNotTriggerRepeatedMidStreamAbort() {
        val dir = "backup/objects/obj_zero"
        val putHits = AtomicInteger(0)
        val interceptor = Interceptor { chain ->
            val req = chain.request()
            when (req.method) {
                "PUT" -> {
                    putHits.incrementAndGet()
                    // Fail immediately at 0 bytes written (pure network outage, NOT mid-stream server buffer wall)
                    throw java.net.SocketTimeoutException("connect/write immediately timed out")
                }
                "PROPFIND" -> Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                    .code(404).message("Not Found").body(ByteArray(0).toResponseBody()).build()
                else -> Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                    .code(405).message("Method Not Allowed").body(ByteArray(0).toResponseBody()).build()
            }
        }

        val entity = CloudEntity("zero", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = WebDavRetryPolicy(
                transientDelaysMs = longArrayOf(10L, 10L),
                rateLimitDelaysMs = longArrayOf(10L, 10L),
                jitterUnitRandom = { 0.0 },
                sleeper = {},
            ),
            uploadPacer = UploadPacer(sleeper = {}),
            logger = {},
            partialConfirmDelaysMs = longArrayOf(),
            sizeCheckDelaysMs = longArrayOf(),
            circuitBreaker = WebDavCircuitBreaker(tripThreshold = 10, sleeper = {}),
        )
        client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
        val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
        field.isAccessible = true
        @Suppress("UNCHECKED_CAST")
        (field.get(client) as MutableSet<String>).add(dir)

        val tmp = File(Files.createTempDirectory("zero-stall").toFile().apply { deleteOnExit() }, "part.aaa").apply {
            writeBytes(ByteArray(256 * 1024))
            deleteOnExit()
        }
        val ex = assertThrows(java.net.SocketTimeoutException::class.java) {
            client.uploadNewFileStrict(
                tmp,
                dir,
                SnapshotRemoteStore.UploadOptions(
                    skipInitialExistsCheck = true,
                    ownedUnreferencedTarget = true,
                    abortOnRepeatedSameOffsetStall = true,
                    minMidStreamStallBytes = 64L * 1024L,
                    repeatedStallAbortThreshold = 2,
                ),
            )
        }
        assertFalse("0-byte timeout must NOT be misclassified as UploadRepeatedStallException", ex is UploadRepeatedStallException)
        assertEquals("Normal retry budget (initial + 2 retries = 3 attempts) must run", 3, putHits.get())
    }

    @Test
    fun countingFileRequestBodyTracksWriteActiveAndStalledTiming() {
        val tmp = File(Files.createTempDirectory("counting-timing").toFile().apply { deleteOnExit() }, "part.bin").apply {
            writeBytes(ByteArray(512 * 1024) { (it % 251).toByte() })
            deleteOnExit()
        }
        val fakeClockNs = AtomicLong(1_000_000_000L) // 1s
        lateinit var body: com.xayah.core.network.io.CountingFileRequestBody
        body = com.xayah.core.network.io.CountingFileRequestBody(
            file = tmp,
            contentType = null,
            clockNs = { fakeClockNs.get() },
            onProgress = { _, _ -> },
        )
        val sink = object : ForwardingSink(Buffer()) {
            var written = 0L
            var chunk1Aged = false
            override fun write(source: Buffer, byteCount: Long) {
                super.write(source, byteCount)
                written += byteCount
                if (!chunk1Aged && written >= 256L * 1024L) {
                    // Simulate 5s of active LAN write completing chunk 1
                    chunk1Aged = true
                    fakeClockNs.addAndGet(5_000_000_000L)
                } else if (written > 256L * 1024L) {
                    // Simulate 90s stall on second 256 KiB chunk before socket closed
                    fakeClockNs.addAndGet(90_000_000_000L)
                    throw java.net.SocketException("Socket closed")
                }
            }
        }.buffer()

        assertThrows(java.net.SocketException::class.java) {
            body.writeTo(sink)
        }
        assertEquals(256L * 1024L, body.bytesWritten)
        assertEquals(5_000L, body.writeActiveMs)
        assertEquals(95_000L, body.writeTotalMs)
        assertEquals(90_000L, body.stalledForMs())

        // Advancing clock after writeTo already exited must NOT inflate stalledForMs()
        fakeClockNs.addAndGet(30_000_000_000L)
        assertEquals(90_000L, body.stalledForMs())
    }

    @Test
    fun countingFileRequestBodyHandlesNegativeNanoTimeValues() {
        val tmp = File(Files.createTempDirectory("counting-neg-ns").toFile().apply { deleteOnExit() }, "part.bin").apply {
            writeBytes(ByteArray(300 * 1024) { (it % 199).toByte() })
            deleteOnExit()
        }
        val fakeClockNs = AtomicLong(-50_000_000_000L) // negative nanoTime
        val body = com.xayah.core.network.io.CountingFileRequestBody(
            file = tmp,
            contentType = null,
            clockNs = { fakeClockNs.get() },
            onProgress = { _, _ -> fakeClockNs.addAndGet(1_000_000_000L) },
        )
        body.writeTo(Buffer())
        assertEquals(300L * 1024L, body.bytesWritten)
        assertEquals(1_000L, body.writeActiveMs)
        assertEquals(2_000L, body.writeTotalMs)
    }

    @Test
    fun webDavUploadStrictSendsOctetStreamContentTypeAndLogsSchemeAndProtocolOnFailure() {
        val seenContentTypes = CopyOnWriteArrayList<String>()
        val logs = CopyOnWriteArrayList<String>()
        val putHits = AtomicInteger(0)

        val interceptor = Interceptor { chain ->
            val req = chain.request()
            when (req.method) {
                "PUT" -> {
                    putHits.incrementAndGet()
                    seenContentTypes += req.body?.contentType()?.toString().orEmpty()
                    throw java.net.SocketTimeoutException("simulated timeout")
                }
                "PROPFIND" -> {
                    Response.Builder()
                        .request(req)
                        .protocol(Protocol.HTTP_1_1)
                        .code(404)
                        .message("Not Found")
                        .body("".toResponseBody(null))
                        .build()
                }
                else -> error("Unexpected method ${req.method}")
            }
        }

        val tmp = File(Files.createTempDirectory("dav-ct").toFile().apply { deleteOnExit() }, "part.aai").apply {
            writeBytes(ByteArray(1024) { 7 })
            deleteOnExit()
        }
        val entity = CloudEntity("ct", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = WebDavRetryPolicy(
                transientDelaysMs = longArrayOf(10L),
                rateLimitDelaysMs = longArrayOf(10L),
                jitterUnitRandom = { 0.0 },
                sleeper = {},
            ),
            uploadPacer = UploadPacer(sleeper = {}),
            logger = { logs += it },
            partialConfirmDelaysMs = longArrayOf(),
            sizeCheckDelaysMs = longArrayOf(),
            circuitBreaker = WebDavCircuitBreaker(tripThreshold = 10, sleeper = {}),
        )
        client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
        val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
        field.isAccessible = true
        @Suppress("UNCHECKED_CAST")
        (field.get(client) as MutableSet<String>).add("obj")

        assertThrows(java.net.SocketTimeoutException::class.java) {
            client.uploadNewFileStrict(
                tmp,
                "obj",
                SnapshotRemoteStore.UploadOptions(skipInitialExistsCheck = true, ownedUnreferencedTarget = true),
            )
        }
        assertTrue("Expected at least one PUT attempt", putHits.get() >= 1)
        assertTrue(
            "Binary PUT must send application/octet-stream Content-Type, saw=$seenContentTypes",
            seenContentTypes.all { it.startsWith("application/octet-stream") },
        )
        assertTrue(
            "Failure diagnostics must log scheme=http, saw=$logs",
            logs.any { "scheme=http" in it && "SocketTimeoutException" in it },
        )
    }

    @Test
    fun webDavUploadStrictLogsNegotiatedProtocolOnRealSocketFailure() {
        val logs = CopyOnWriteArrayList<String>()
        val server = ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"))
        val stopServer = AtomicBoolean(false)
        val serverThread = Thread {
            while (!stopServer.get()) {
                val sock = try {
                    server.accept()
                } catch (_: IOException) {
                    break
                }
                Thread {
                    sock.use { s ->
                        val input = s.getInputStream()
                        val requestLine = readLine(input)
                        val headers = mutableListOf<String>()
                        while (true) {
                            val line = readLine(input)
                            if (line.isEmpty()) break
                            headers += line
                        }
                        if (requestLine.startsWith("PUT ")) {
                            // Read a small prefix of the request body then abruptly close socket
                            val buf = ByteArray(1024)
                            runCatching { input.read(buf) }
                            runCatching { s.setSoLinger(true, 0) }
                        } else if (requestLine.startsWith("PROPFIND ")) {
                            val out = s.getOutputStream()
                            val resp = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            out.write(resp.toByteArray(Charsets.US_ASCII))
                            out.flush()
                        }
                    }
                }.start()
            }
        }.apply { isDaemon = true; start() }

        try {
            val port = server.localPort
            val entity = CloudEntity("proto", CloudType.WEBDAV, "http://127.0.0.1:$port/dav", "u", "p", "backup", "{}", true)
            val client = WebDAVClientImpl(
                entity = entity,
                extra = WebDAVExtra(insecure = false),
                retryPolicy = WebDavRetryPolicy(
                    transientDelaysMs = longArrayOf(),
                    rateLimitDelaysMs = longArrayOf(),
                    jitterUnitRandom = { 0.0 },
                    sleeper = {},
                ),
                uploadPacer = UploadPacer(sleeper = {}),
                logger = { logs += it },
                partialConfirmDelaysMs = longArrayOf(),
                sizeCheckDelaysMs = longArrayOf(),
                circuitBreaker = WebDavCircuitBreaker(tripThreshold = 10, sleeper = {}),
            )
            client.connectForTest(OkHttpClient.Builder().build())
            val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
            field.isAccessible = true
            @Suppress("UNCHECKED_CAST")
            (field.get(client) as MutableSet<String>).add("obj")

            val tmp = File(Files.createTempDirectory("dav-proto").toFile().apply { deleteOnExit() }, "part.aai").apply {
                writeBytes(ByteArray(2 * 1024 * 1024) { (it % 251).toByte() })
                deleteOnExit()
            }
            assertThrows(IOException::class.java) {
                client.uploadNewFileStrict(
                    tmp,
                    "obj",
                    SnapshotRemoteStore.UploadOptions(skipInitialExistsCheck = true, ownedUnreferencedTarget = true),
                )
            }
            assertTrue(
                "Failure diagnostics must retain protocol=http/1.1 even after EventListener.callFailed, saw=$logs",
                logs.any { "scheme=http" in it && "protocol=http/1.1" in it },
            )
        } finally {
            stopServer.set(true)
            runCatching { server.close() }
            serverThread.join(2000L)
        }
    }

    @Test
    fun sameStallOffsetBandCoversEmpiricalTcpJitterOnSubParts() {
        val entity = CloudEntity("band", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = WebDavRetryPolicy(sleeper = {}),
            uploadPacer = UploadPacer(sleeper = {}),
            logger = {},
            partialConfirmDelaysMs = longArrayOf(),
            sizeCheckDelaysMs = longArrayOf(),
        )
        // Empirical 113.8 MiB s01.s01 sub-part with 4.75 MiB LAN TCP SO_SNDBUF jitter between unlimited & paced attempts
        val s01s01Size = 119_304_648L
        val pacedStall = 45_613_056L
        val unlimitedOvershootStall = pacedStall + 4_980_736L // +4.75 MiB
        assertTrue(
            "4.75 MiB empirical TCP jitter on 113.8 MiB sub-part must match same-offset band",
            client.isSameStallOffsetBand(unlimitedOvershootStall, pacedStall, s01s01Size),
        )
        assertFalse(
            "12 MiB difference on 113.8 MiB sub-part must NOT match same-offset band",
            client.isSameStallOffsetBand(pacedStall + 12L * 1024L * 1024L, pacedStall, s01s01Size),
        )
    }

    @Test
    fun repeatedSameOffsetMidStreamTcpResetAbortsEarlyWithoutTrippingCircuitBreaker() {
        val dir = "backup/objects/obj_rst"
        val putHits = AtomicInteger(0)
        val circuitSleeps = mutableListOf<Long>()
        val payloadBytes = ByteArray(1024 * 1024) { (it % 239).toByte() }
        val resetCutoff = 512L * 1024L

        val interceptor = Interceptor { chain ->
            val req = chain.request()
            when (req.method) {
                "PUT" -> {
                    putHits.incrementAndGet()
                    val sink = object : ForwardingSink(Buffer()) {
                        var total = 0L
                        override fun write(source: Buffer, byteCount: Long) {
                            if (total >= resetCutoff) {
                                throw java.net.SocketException("Connection reset by peer")
                            }
                            super.write(source, byteCount)
                            total += byteCount
                        }
                    }.buffer()
                    req.body?.writeTo(sink)
                    error("unreachable")
                }
                "PROPFIND" -> Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                    .code(404).message("Not Found").body(ByteArray(0).toResponseBody()).build()
                else -> error("Unexpected ${req.method}")
            }
        }

        val entity = CloudEntity("rst", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
        val breaker = WebDavCircuitBreaker(
            tripThreshold = 1,
            cooldownScheduleMs = longArrayOf(300_000L),
            sleeper = { circuitSleeps += it },
        )
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = WebDavRetryPolicy(jitterUnitRandom = { 0.0 }, sleeper = {}),
            uploadPacer = UploadPacer(sleeper = {}),
            logger = {},
            partialConfirmDelaysMs = longArrayOf(),
            sizeCheckDelaysMs = longArrayOf(),
            circuitBreaker = breaker,
        )
        client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
        val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
        field.isAccessible = true
        @Suppress("UNCHECKED_CAST")
        (field.get(client) as MutableSet<String>).add(dir)

        val tmp = File(Files.createTempDirectory("rst-stall").toFile().apply { deleteOnExit() }, "part.aai").apply {
            writeBytes(payloadBytes)
            deleteOnExit()
        }
        val ex = assertThrows(UploadRepeatedStallException::class.java) {
            client.uploadNewFileStrict(
                tmp,
                dir,
                SnapshotRemoteStore.UploadOptions(
                    skipInitialExistsCheck = true,
                    ownedUnreferencedTarget = true,
                    abortOnRepeatedSameOffsetStall = true,
                    minMidStreamStallBytes = 64L * 1024L,
                    repeatedStallAbortThreshold = 2,
                ),
            )
        }
        assertEquals(2, putHits.get())
        assertEquals(resetCutoff, ex.stalledAtBytes)
        assertTrue("Mid-stream TCP reset should not trip circuit breaker cooldown", circuitSleeps.isEmpty())
    }

    @Test
    fun repeatedSameOffsetMidStreamSslAndAbortResetsAbortEarly() {
        val dir = "backup/objects/obj_ssl_abort"
        val payloadBytes = ByteArray(1024 * 1024) { (it % 227).toByte() }
        val resetCutoff = 512L * 1024L

        fun runCase(thrower: () -> Throwable) {
            val putHits = AtomicInteger(0)
            val interceptor = Interceptor { chain ->
                val req = chain.request()
                when (req.method) {
                    "PUT" -> {
                        putHits.incrementAndGet()
                        val sink = object : ForwardingSink(Buffer()) {
                            var total = 0L
                            override fun write(source: Buffer, byteCount: Long) {
                                if (total >= resetCutoff) {
                                    throw thrower()
                                }
                                super.write(source, byteCount)
                                total += byteCount
                            }
                        }.buffer()
                        req.body?.writeTo(sink)
                        error("unreachable")
                    }
                    "PROPFIND" -> Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                        .code(404).message("Not Found").body(ByteArray(0).toResponseBody()).build()
                    else -> error("Unexpected ${req.method}")
                }
            }
            val entity = CloudEntity("ssl-abort", CloudType.WEBDAV, "https://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
            val client = WebDAVClientImpl(
                entity = entity,
                extra = WebDAVExtra(insecure = true),
                retryPolicy = WebDavRetryPolicy(jitterUnitRandom = { 0.0 }, sleeper = {}),
                uploadPacer = UploadPacer(sleeper = {}),
                logger = {},
                partialConfirmDelaysMs = longArrayOf(),
                sizeCheckDelaysMs = longArrayOf(),
                circuitBreaker = WebDavCircuitBreaker(tripThreshold = 5, sleeper = {}),
            )
            client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
            val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
            field.isAccessible = true
            @Suppress("UNCHECKED_CAST")
            (field.get(client) as MutableSet<String>).add(dir)

            val tmp = File(Files.createTempDirectory("ssl-abort").toFile().apply { deleteOnExit() }, "part.aai").apply {
                writeBytes(payloadBytes)
                deleteOnExit()
            }
            val ex = assertThrows(UploadRepeatedStallException::class.java) {
                client.uploadNewFileStrict(
                    tmp,
                    dir,
                    SnapshotRemoteStore.UploadOptions(
                        skipInitialExistsCheck = true,
                        ownedUnreferencedTarget = true,
                        abortOnRepeatedSameOffsetStall = true,
                        minMidStreamStallBytes = 64L * 1024L,
                        repeatedStallAbortThreshold = 2,
                    ),
                )
            }
            assertEquals(2, putHits.get())
            assertEquals(resetCutoff, ex.stalledAtBytes)
        }

        // Conscrypt HTTPS mid-stream reset (SSLException with null cause)
        runCase { javax.net.ssl.SSLException("Write error: ssl=0x1: I/O error during system call, Broken pipe") }
        // Android Bionic ECONNABORTED ("Software caused connection abort", not "aborted")
        runCase { java.net.SocketException("Software caused connection abort") }
    }

    @Test
    fun repeatedSameOffsetStallAbortDoesNotDoublePenalizePacer() {
        val dir = "backup/objects/obj_pacer_once"
        val payloadBytes = ByteArray(1024 * 1024) { (it % 233).toByte() }
        val stallCutoff = 512L * 1024L

        val interceptor = Interceptor { chain ->
            val req = chain.request()
            when (req.method) {
                "PUT" -> {
                    val sink = object : ForwardingSink(Buffer()) {
                        var total = 0L
                        override fun write(source: Buffer, byteCount: Long) {
                            if (total >= stallCutoff) {
                                throw java.net.SocketTimeoutException("simulated stall")
                            }
                            super.write(source, byteCount)
                            total += byteCount
                        }
                    }.buffer()
                    req.body?.writeTo(sink)
                    error("unreachable")
                }
                "PROPFIND" -> Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                    .code(404).message("Not Found").body(ByteArray(0).toResponseBody()).build()
                else -> error("Unexpected ${req.method}")
            }
        }

        val pacer = UploadPacer(sleeper = {})
        val entity = CloudEntity("pacer-once", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = WebDavRetryPolicy(jitterUnitRandom = { 0.0 }, sleeper = {}),
            uploadPacer = pacer,
            logger = {},
            partialConfirmDelaysMs = longArrayOf(),
            sizeCheckDelaysMs = longArrayOf(),
            circuitBreaker = WebDavCircuitBreaker(tripThreshold = 3, sleeper = {}),
        )
        client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
        val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
        field.isAccessible = true
        @Suppress("UNCHECKED_CAST")
        (field.get(client) as MutableSet<String>).add(dir)

        val tmp = File(Files.createTempDirectory("pacer-once").toFile().apply { deleteOnExit() }, "part.aai").apply {
            writeBytes(payloadBytes)
            deleteOnExit()
        }
        assertThrows(UploadRepeatedStallException::class.java) {
            client.uploadNewFileStrict(
                tmp,
                dir,
                SnapshotRemoteStore.UploadOptions(
                    skipInitialExistsCheck = true,
                    ownedUnreferencedTarget = true,
                    abortOnRepeatedSameOffsetStall = true,
                    minMidStreamStallBytes = 64L * 1024L,
                    repeatedStallAbortThreshold = 2,
                ),
            )
        }
        val snap = pacer.snapshot()
        // Fallback reference 8 MiB/s halved ONCE -> 4 MiB/s & 5000ms delay (NOT double-halved to 2 MiB/s & 15000ms)
        assertEquals(4L * 1024L * 1024L, snap.currentRateLimitBytesPerSec)
        assertEquals(5_000L, snap.currentInterPartDelayMs)
    }

    @Test
    fun head200WithoutContentLengthIsTreatedAsUnknownExistingSizeNotAbsent() {
        val dir = "backup/objects/obj_head_nolen"
        val putHits = AtomicInteger(0)
        val deleteHits = AtomicInteger(0)
        val existsOnServer = AtomicBoolean(false)

        val interceptor = Interceptor { chain ->
            val req = chain.request()
            val rel = req.url.encodedPath.removePrefix("/dav").trim('/')
            when (req.method) {
                "PUT" -> {
                    val attempt = putHits.incrementAndGet()
                    if (attempt == 1) {
                        existsOnServer.set(true)
                        throw java.net.SocketTimeoutException("lost response after partial")
                    }
                    // Second attempt succeeds after partial was deleted
                    existsOnServer.set(true)
                    Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                        .code(201).message("Created").body(ByteArray(0).toResponseBody()).build()
                }
                "PROPFIND" -> {
                    if (!existsOnServer.get()) {
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                            .code(404).message("Not Found").body(ByteArray(0).toResponseBody()).build()
                    } else if (putHits.get() >= 2) {
                        val xml = """<?xml version="1.0"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>/dav/$rel</d:href><d:propstat><d:prop><d:resourcetype/><d:getcontentlength>4096</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                            .code(207).message("Multi-Status").body(xml.toResponseBody()).build()
                    } else {
                        // PROPFIND omits DAV:getcontentlength -> triggers HEAD fallback
                        val xml = """<?xml version="1.0"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>/dav/$rel</d:href><d:propstat><d:prop><d:resourcetype/></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                            .code(207).message("Multi-Status").body(xml.toResponseBody()).build()
                    }
                }
                "HEAD" -> {
                    // HEAD 200 OK without Content-Length header
                    Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                        .code(200).message("OK").body(ByteArray(0).toResponseBody()).build()
                }
                "DELETE" -> {
                    deleteHits.incrementAndGet()
                    existsOnServer.set(false)
                    Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                        .code(204).message("No Content").body(ByteArray(0).toResponseBody()).build()
                }
                else -> error("Unexpected ${req.method}")
            }
        }

        val entity = CloudEntity("head-nolen", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = WebDavRetryPolicy(jitterUnitRandom = { 0.0 }, sleeper = {}),
            uploadPacer = UploadPacer(sleeper = {}),
            logger = {},
            partialConfirmDelaysMs = longArrayOf(),
            sizeCheckDelaysMs = longArrayOf(),
            circuitBreaker = WebDavCircuitBreaker(tripThreshold = 5, sleeper = {}),
        )
        client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
        val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
        field.isAccessible = true
        @Suppress("UNCHECKED_CAST")
        (field.get(client) as MutableSet<String>).add(dir)

        val tmp = File(Files.createTempDirectory("head-nolen").toFile().apply { deleteOnExit() }, "part.bin").apply {
            writeBytes(ByteArray(4096) { 3 })
            deleteOnExit()
        }
        client.uploadNewFileStrict(
            tmp,
            dir,
            SnapshotRemoteStore.UploadOptions(skipInitialExistsCheck = true, ownedUnreferencedTarget = true),
        )
        assertEquals("Owned existing remote file with unknown HEAD Content-Length must be deleted before retry", 1, deleteHits.get())
        assertEquals(2, putHits.get())
    }

    @Test
    fun circuitBreakerRestoresOpenStateOnNonIoExceptionAndInterruptedProbe() {
        var now = 1_000L
        val breaker = WebDavCircuitBreaker(
            tripThreshold = 1,
            cooldownScheduleMs = longArrayOf(1_000L),
            maxCooldownCycles = 1,
            clockMs = { now },
            sleeper = { now += it },
        )
        assertTrue(breaker.onRateLimitHit(429))
        assertEquals(WebDavCircuitBreaker.State.OPEN, breaker.snapshot().state)

        // Non-IOException (e.g. RuntimeException / CancellationException) must NOT leave breaker stuck in HALF_OPEN
        assertThrows(IllegalStateException::class.java) {
            breaker.beforeDataUpload(probe = { throw IllegalStateException("unexpected runtime failure") })
        }
        assertEquals(WebDavCircuitBreaker.State.OPEN, breaker.snapshot().state)
        assertEquals(0, breaker.snapshot().cooldownCyclesCompleted)

        // InterruptedIOException while thread is interrupted must propagate interruption without consuming a cycle
        try {
            assertThrows(java.io.InterruptedIOException::class.java) {
                breaker.beforeDataUpload(probe = {
                    Thread.currentThread().interrupt()
                    throw java.io.InterruptedIOException("cancelled")
                })
            }
            assertEquals(WebDavCircuitBreaker.State.OPEN, breaker.snapshot().state)
            assertEquals(0, breaker.snapshot().cooldownCyclesCompleted)
        } finally {
            Thread.interrupted()
        }
    }

    @Test
    fun countingFileRequestBodyFlushesBufferedTailBeforeWriteEnd() {
        val tmp = File(Files.createTempDirectory("counting-flush").toFile().apply { deleteOnExit() }, "tail.bin").apply {
            writeBytes(ByteArray(100) { it.toByte() })
            deleteOnExit()
        }
        var flushedBeforeWriteEnd = false
        var completedAtWriteEnd = false
        val downstream = Buffer()
        val bufferedSink = downstream.buffer() // RealBufferedSink buffers up to 8192 bytes until flush()
        val body = com.xayah.core.network.io.CountingFileRequestBody(
            file = tmp,
            contentType = null,
            onWriteEnd = {
                flushedBeforeWriteEnd = downstream.size == 100L
                completedAtWriteEnd = true
            },
            onProgress = { _, _ -> },
        )
        body.writeTo(bufferedSink)
        assertTrue("writeTo must flush tail bytes before onWriteEnd stops watchdog", flushedBeforeWriteEnd)
        assertTrue(completedAtWriteEnd)
        assertTrue("isWriteCompleted must be true after flush succeeds", body.isWriteCompleted)
        assertEquals(com.xayah.core.network.io.CountingFileRequestBody.STAGE_DONE, body.activeStage)
    }

    @Test
    fun countingFileRequestBodyFlushFailureKeepsWriteIncompleteAndRecordsFlushStage() {
        val tmp = File(Files.createTempDirectory("counting-flush-fail").toFile().apply { deleteOnExit() }, "tail.bin").apply {
            writeBytes(ByteArray(100) { it.toByte() })
            deleteOnExit()
        }
        val failingSink = object : ForwardingSink(Buffer()) {
            override fun flush() {
                throw IOException("simulated flush reset")
            }
        }.buffer()
        val body = com.xayah.core.network.io.CountingFileRequestBody(
            file = tmp,
            contentType = null,
            onProgress = { _, _ -> },
        )
        assertThrows(IOException::class.java) {
            body.writeTo(failingSink)
        }
        assertEquals(100L, body.bytesWritten)
        assertFalse("isWriteCompleted must remain false when sink.flush() throws", body.isWriteCompleted)
        assertEquals(com.xayah.core.network.io.CountingFileRequestBody.STAGE_FLUSH, body.activeStage)
    }

    @Test
    fun midStreamResetsDetectOkHttpUnexpectedEndOfStreamAndConscryptSslAndLogStageAndProbe() {
        val dir = "backup/objects/obj_ssl_eof"
        val cases = listOf<Pair<String, () -> IOException>>(
            "okhttp-eof" to { IOException("unexpected end of stream on http://127.0.0.1:5244/...", java.io.EOFException("\\n not found: limit=0")) },
            "conscrypt-closed" to { javax.net.ssl.SSLException("Connection closed by peer") },
            "conscrypt-timeout" to { javax.net.ssl.SSLException("Write error: ssl=0x123: I/O error during system call, Connection timed out") },
        )
        for ((label, errorFactory) in cases) {
            val statusLogs = CopyOnWriteArrayList<String>()
            val putAttempts = AtomicInteger(0)
            val interceptor = Interceptor { chain ->
                val req = chain.request()
                when (req.method) {
                    "PUT" -> {
                        putAttempts.incrementAndGet()
                        // Write half the file, then throw mid-stream transport error
                        val body = req.body!!
                        val limitedSink = object : ForwardingSink(Buffer()) {
                            private var seen = 0L
                            override fun write(source: Buffer, byteCount: Long) {
                                val next = seen + byteCount
                                if (next > 512 * 1024L) {
                                    throw errorFactory()
                                }
                                seen = next
                                super.write(source, byteCount)
                            }
                        }.buffer()
                        body.writeTo(limitedSink)
                        error("unreachable")
                    }
                    "PROPFIND" -> Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                        .code(404).message("Not Found").body(ByteArray(0).toResponseBody()).build()
                    else -> error("Unexpected ${req.method}")
                }
            }
            val entity = CloudEntity("test-$label", CloudType.WEBDAV, "https://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
            val client = WebDAVClientImpl(
                entity = entity,
                extra = WebDAVExtra(insecure = true),
                retryPolicy = WebDavRetryPolicy(jitterUnitRandom = { 0.0 }, sleeper = {}),
                uploadPacer = UploadPacer(sleeper = {}),
                logger = {},
                partialConfirmDelaysMs = longArrayOf(),
                sizeCheckDelaysMs = longArrayOf(),
                circuitBreaker = WebDavCircuitBreaker(tripThreshold = 5, sleeper = {}),
            )
            client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
            val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
            field.isAccessible = true
            @Suppress("UNCHECKED_CAST")
            (field.get(client) as MutableSet<String>).add(dir)

            val tmp = File(Files.createTempDirectory("mid-$label").toFile().apply { deleteOnExit() }, "part.bin").apply {
                writeBytes(ByteArray(1024 * 1024) { 7 })
                deleteOnExit()
            }
            val ex = assertThrows("Case $label must abort on repeated same-offset mid-stream error", UploadRepeatedStallException::class.java) {
                client.uploadNewFileStrict(
                    tmp,
                    dir,
                    SnapshotRemoteStore.UploadOptions(
                        skipInitialExistsCheck = true,
                        ownedUnreferencedTarget = true,
                        abortOnRepeatedSameOffsetStall = true,
                        minMidStreamStallBytes = 256L * 1024L,
                        repeatedStallAbortThreshold = 2,
                        onStatus = { statusLogs += it },
                    ),
                )
            }
            assertEquals("Case $label should abort after 2 attempts", 2, putAttempts.get())
            assertTrue("Abort message should include probeResult=absent: ${ex.message}", ex.message!!.contains("probeResult=absent"))
            assertTrue("Abort message should include writeStage=: ${ex.message}", ex.message!!.contains("writeStage="))
            assertTrue("Abort message should include readMs= and socketWriteMs=: ${ex.message}", ex.message!!.contains("readMs=") && ex.message!!.contains("socketWriteMs="))
        }
    }

    @Test
    fun lostResponsePutAcceptedWithoutPenalizingPacerOrTrippingCircuitBreakerAndRetriesOnReconfirmRollback() {
        val dir = "backup/objects/obj_lost_resp"
        val stored = ConcurrentHashMap<String, ByteArray>()
        val putHits = AtomicInteger(0)
        val probeCounts = ConcurrentHashMap<String, AtomicInteger>()
        val breakerSleeps = CopyOnWriteArrayList<Long>()

        val interceptor = Interceptor { chain ->
            val req = chain.request()
            val rel = req.url.encodedPath.removePrefix("/dav").trim('/')
            when (req.method) {
                "PUT" -> {
                    putHits.incrementAndGet()
                    val data = Buffer().also { req.body!!.writeTo(it) }.readByteArray()
                    stored[rel] = data
                    // Simulate readTimeout during awaitResponse after server received full body
                    throw java.net.SocketTimeoutException("timeout")
                }
                "PROPFIND" -> {
                    val c = probeCounts.computeIfAbsent(rel) { AtomicInteger(0) }.incrementAndGet()
                    // For rollback.bin: first probe returns full size, second reconfirm probe rolls back (404),
                    // forcing retry; on 2nd PUT, both probes confirm full size.
                    val data = if (rel.endsWith("rollback.bin") && c == 2) {
                        stored.remove(rel)
                        null
                    } else {
                        stored[rel]
                    }
                    if (data == null) {
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                            .code(404).message("Not Found").body(ByteArray(0).toResponseBody()).build()
                    } else {
                        val xml = """<?xml version="1.0"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>/dav/$rel</d:href><d:propstat><d:prop><d:resourcetype/><d:getcontentlength>${data.size}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                            .code(207).message("Multi-Status").body(xml.toResponseBody()).build()
                    }
                }
                else -> error("Unexpected ${req.method}")
            }
        }

        val entity = CloudEntity("lost-resp", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
        val pacer = UploadPacer(sleeper = {})
        val breaker = WebDavCircuitBreaker(
            tripThreshold = 2,
            cooldownScheduleMs = longArrayOf(300_000L),
            sleeper = { breakerSleeps += it },
        )
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = WebDavRetryPolicy(jitterUnitRandom = { 0.0 }, sleeper = {}),
            uploadPacer = pacer,
            logger = {},
            partialConfirmDelaysMs = longArrayOf(),
            sizeCheckDelaysMs = longArrayOf(),
            circuitBreaker = breaker,
        )
        client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
        val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
        field.isAccessible = true
        @Suppress("UNCHECKED_CAST")
        (field.get(client) as MutableSet<String>).add(dir)

        val tmpDir = Files.createTempDirectory("lost-resp").toFile().apply { deleteOnExit() }
        // 3 consecutive lost-response PUTs that actually succeeded on server must NOT throttle pacer or open breaker!
        repeat(3) { idx ->
            val f = File(tmpDir, "ok_$idx.bin").apply { writeBytes(ByteArray(4096) { idx.toByte() }) }
            client.uploadNewFileStrict(
                f,
                dir,
                SnapshotRemoteStore.UploadOptions(skipInitialExistsCheck = true, ownedUnreferencedTarget = true),
            )
        }
        assertEquals("Accepted lost-response PUTs must not trigger circuit breaker sleeps", emptyList<Long>(), breakerSleeps)
        assertEquals("Accepted lost-response PUTs must not throttle UploadPacer", 0L, pacer.currentRateLimitBytesPerSec())
        assertEquals(WebDavCircuitBreaker.State.CLOSED, breaker.snapshot().state)

        // Rollback during reconfirm probe must cleanly retry instead of abandoning immediately
        val rbFile = File(tmpDir, "rollback.bin").apply { writeBytes(ByteArray(4096) { 9 }) }
        val beforePuts = putHits.get()
        client.uploadNewFileStrict(
            rbFile,
            dir,
            SnapshotRemoteStore.UploadOptions(skipInitialExistsCheck = true, ownedUnreferencedTarget = true),
        )
        assertEquals("Rollback on reconfirm must retry and succeed on 2nd PUT", beforePuts + 2, putHits.get())
    }

    @Test
    fun probeEntryMatchesLiteralPlusSignInRemotePath() {
        val dir = "backup/My+Cloud"
        val fileRel = "$dir/part+1.bin"
        val interceptor = Interceptor { chain ->
            val req = chain.request()
            assertEquals("PROPFIND", req.method)
            // RFC 3986 server returning %2B for '+' while OkHttp keeps literal '+' in request URL
            val xml = """<?xml version="1.0"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>/dav/backup/My%2BCloud/part%2B1.bin</d:href><d:propstat><d:prop><d:resourcetype/><d:getcontentlength>1234</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
            Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                .code(207).message("Multi-Status").body(xml.toResponseBody()).build()
        }
        val entity = CloudEntity("plus-path", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = WebDavRetryPolicy(sleeper = {}),
            uploadPacer = UploadPacer(sleeper = {}),
            logger = {},
            partialConfirmDelaysMs = longArrayOf(),
            sizeCheckDelaysMs = longArrayOf(),
        )
        client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
        assertTrue("existsStrict must match '+' when server returns %2B", client.existsStrict(fileRel))
    }

    @Test
    fun circuitBreakerSerializesConcurrentHalfOpenProbes() {
        val nowMs = AtomicLong(1_000L)
        val breaker = WebDavCircuitBreaker(
            tripThreshold = 1,
            cooldownScheduleMs = longArrayOf(0L),
            maxCooldownCycles = 2,
            clockMs = { nowMs.get() },
            sleeper = {},
        )
        assertTrue(breaker.onRateLimitHit(429))

        val probeStarted = java.util.concurrent.CountDownLatch(1)
        val releaseProbe = java.util.concurrent.CountDownLatch(1)
        val secondFinished = java.util.concurrent.CountDownLatch(1)
        val probeCalls = AtomicInteger(0)
        val errors = CopyOnWriteArrayList<Throwable>()

        val t1 = Thread {
            runCatching {
                breaker.beforeDataUpload(probe = {
                    probeCalls.incrementAndGet()
                    probeStarted.countDown()
                    assertTrue(releaseProbe.await(5, java.util.concurrent.TimeUnit.SECONDS))
                })
            }.onFailure { errors += it }
        }
        val t2 = Thread {
            runCatching {
                assertTrue(probeStarted.await(5, java.util.concurrent.TimeUnit.SECONDS))
                breaker.beforeDataUpload(probe = {
                    probeCalls.incrementAndGet()
                })
                secondFinished.countDown()
            }.onFailure { errors += it }
        }
        t1.start()
        t2.start()
        assertTrue(probeStarted.await(5, java.util.concurrent.TimeUnit.SECONDS))
        // Thread 2 must NOT bypass HALF_OPEN while Thread 1's probe is still in flight
        assertFalse("Second caller must wait until in-flight HALF_OPEN probe completes", secondFinished.await(150, java.util.concurrent.TimeUnit.MILLISECONDS))
        releaseProbe.countDown()
        t1.join(5_000L)
        t2.join(5_000L)
        assertTrue("Unexpected thread errors: $errors", errors.isEmpty())
        assertEquals("Only one probe should run for concurrent HALF_OPEN waiters", 1, probeCalls.get())
        assertEquals(WebDavCircuitBreaker.State.CLOSED, breaker.snapshot().state)
    }

    @Test
    fun sinkFlushFailureWithFullRemoteFileCleansOwnedFileAndRetries() {
        val dir = "backup/objects/obj_flush_cleanup"
        val files = linkedMapOf<String, ByteArray>()
        val putHits = AtomicInteger(0)
        val deleteHits = AtomicInteger(0)
        val logs = CopyOnWriteArrayList<String>()
        val payload = ByteArray(16 * 1024) { (it % 251).toByte() } // exact multiple of Okio 8 KiB segment

        val interceptor = Interceptor { chain ->
            val req = chain.request()
            val rel = req.url.encodedPath.removePrefix("/dav").trim('/')
            when (req.method) {
                "PUT" -> {
                    val hit = putHits.incrementAndGet()
                    if (hit == 1) {
                        val sink = object : ForwardingSink(Buffer()) {
                            override fun flush() {
                                // Server already received full payload before flush fails on client side
                                files[rel] = payload.copyOf()
                                throw java.net.SocketException("flush failed after full emit")
                            }
                        }.buffer()
                        req.body?.writeTo(sink)
                        error("unreachable")
                    } else {
                        val buf = Buffer()
                        req.body?.writeTo(buf)
                        files[rel] = buf.readByteArray()
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                            .code(201).message("Created").body(ByteArray(0).toResponseBody()).build()
                    }
                }
                "DELETE" -> {
                    deleteHits.incrementAndGet()
                    files.remove(rel)
                    Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                        .code(204).message("No Content").body(ByteArray(0).toResponseBody()).build()
                }
                "PROPFIND" -> {
                    val stored = files[rel]
                    if (stored == null) {
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                            .code(404).message("Not Found").body(ByteArray(0).toResponseBody()).build()
                    } else {
                        val xml = """<?xml version="1.0"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>/dav/$rel</d:href><d:propstat><d:prop><d:resourcetype/><d:getcontentlength>${stored.size}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                            .code(207).message("Multi-Status").body(xml.toResponseBody()).build()
                    }
                }
                else -> Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                    .code(405).message("Method Not Allowed").body(ByteArray(0).toResponseBody()).build()
            }
        }

        val entity = CloudEntity("flush-cleanup", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = WebDavRetryPolicy(
                transientDelaysMs = longArrayOf(10L, 10L),
                rateLimitDelaysMs = longArrayOf(10L, 10L),
                jitterUnitRandom = { 0.0 },
                sleeper = {},
            ),
            uploadPacer = UploadPacer(sleeper = {}),
            logger = { logs += it },
            partialConfirmDelaysMs = longArrayOf(),
            sizeCheckDelaysMs = longArrayOf(),
            circuitBreaker = WebDavCircuitBreaker(tripThreshold = 10, sleeper = {}),
        )
        client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
        val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
        field.isAccessible = true
        @Suppress("UNCHECKED_CAST")
        (field.get(client) as MutableSet<String>).add(dir)

        val tmp = File(Files.createTempDirectory("flush-cleanup").toFile().apply { deleteOnExit() }, "part.aai").apply {
            writeBytes(payload)
            deleteOnExit()
        }
        client.uploadNewFileStrict(
            tmp,
            dir,
            SnapshotRemoteStore.UploadOptions(skipInitialExistsCheck = true, ownedUnreferencedTarget = true),
        )
        assertEquals("Should retry after cleaning unconfirmed full-size file", 2, putHits.get())
        assertEquals("Must delete unconfirmed full-size owned file before retrying", 1, deleteHits.get())
        assertTrue(
            "Expected unconfirmed-write cleanup retry log, got $logs",
            logs.any { "PUT unconfirmed-write full-size cleanup retry" in it },
        )
    }

    @Test
    fun repeatedStallProbeFailureLogsProbeErrorAndPropagatesThreadInterrupt() {
        val dir = "backup/objects/obj_probe_err"
        val payload = ByteArray(1024 * 1024) { (it % 251).toByte() }
        val stallCutoff = 512L * 1024L
        val logs = CopyOnWriteArrayList<String>()
        val putHits = AtomicInteger(0)
        val interruptOnProbe = AtomicBoolean(false)

        val interceptor = Interceptor { chain ->
            val req = chain.request()
            when (req.method) {
                "PUT" -> {
                    putHits.incrementAndGet()
                    val sink = object : ForwardingSink(Buffer()) {
                        var total = 0L
                        override fun write(source: Buffer, byteCount: Long) {
                            if (total >= stallCutoff) {
                                throw java.net.SocketTimeoutException("simulated stall")
                            }
                            super.write(source, byteCount)
                            total += byteCount
                        }
                    }.buffer()
                    req.body?.writeTo(sink)
                    error("unreachable")
                }
                "PROPFIND" -> {
                    if (putHits.get() < 2) {
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                            .code(404).message("Not Found").body(ByteArray(0).toResponseBody()).build()
                    } else if (interruptOnProbe.get()) {
                        Thread.currentThread().interrupt()
                        throw java.io.InterruptedIOException("cancelled during repeated-stall probe")
                    } else {
                        throw IOException("probe link down")
                    }
                }
                else -> Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                    .code(405).message("Method Not Allowed").body(ByteArray(0).toResponseBody()).build()
            }
        }

        val entity = CloudEntity("probe-err", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = WebDavRetryPolicy(
                transientDelaysMs = longArrayOf(10L, 10L),
                rateLimitDelaysMs = longArrayOf(10L, 10L),
                jitterUnitRandom = { 0.0 },
                sleeper = {},
            ),
            uploadPacer = UploadPacer(sleeper = {}),
            logger = { logs += it },
            partialConfirmDelaysMs = longArrayOf(),
            sizeCheckDelaysMs = longArrayOf(),
            circuitBreaker = WebDavCircuitBreaker(tripThreshold = 10, sleeper = {}),
        )
        client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
        val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
        field.isAccessible = true
        @Suppress("UNCHECKED_CAST")
        (field.get(client) as MutableSet<String>).add(dir)

        val tmp = File(Files.createTempDirectory("probe-err").toFile().apply { deleteOnExit() }, "part.aai").apply {
            writeBytes(payload)
            deleteOnExit()
        }

        // Case 1: probe IOException on abort must log probe_error(...) instead of absent
        val ex = assertThrows(UploadRepeatedStallException::class.java) {
            client.uploadNewFileStrict(
                tmp,
                dir,
                SnapshotRemoteStore.UploadOptions(
                    skipInitialExistsCheck = true,
                    ownedUnreferencedTarget = true,
                    abortOnRepeatedSameOffsetStall = true,
                    minMidStreamStallBytes = 64L * 1024L,
                    repeatedStallAbortThreshold = 2,
                ),
            )
        }
        assertTrue(
            "Abort message must record probe_error instead of false absent: ${ex.message}",
            ex.message!!.contains("probeResult=probe_error("),
        )

        // Case 2: thread interruption during repeated-stall probe must propagate InterruptedIOException
        putHits.set(0)
        interruptOnProbe.set(true)
        try {
            assertThrows(java.io.InterruptedIOException::class.java) {
                client.uploadNewFileStrict(
                    tmp,
                    dir,
                    SnapshotRemoteStore.UploadOptions(
                        skipInitialExistsCheck = true,
                        ownedUnreferencedTarget = true,
                        abortOnRepeatedSameOffsetStall = true,
                        minMidStreamStallBytes = 64L * 1024L,
                        repeatedStallAbortThreshold = 2,
                    ),
                )
            }
        } finally {
            Thread.interrupted() // clear interrupt flag for subsequent tests
        }
    }

    @Test
    fun delayedHttp412AfterLostResponseAcceptsConfirmedFullFileAndCleansDelayedPartial() {
        val dir = "backup/objects/obj_delayed_412"
        val payload = ByteArray(16 * 1024) { (it % 251).toByte() }

        // Scenario A: attempt 0 completes writeTo+flush, loses response, immediate probe sees 404,
        // then during backoff async gateway commits full file -> attempt 1 gets HTTP 412 -> accepted!
        run {
            val files = linkedMapOf<String, ByteArray>()
            val putHits = AtomicInteger(0)
            val logs = CopyOnWriteArrayList<String>()
            val interceptor = Interceptor { chain ->
                val req = chain.request()
                val rel = req.url.encodedPath.removePrefix("/dav").trim('/')
                when (req.method) {
                    "PUT" -> {
                        val hit = putHits.incrementAndGet()
                        if (hit == 1) {
                            val buf = Buffer()
                            req.body?.writeTo(buf)
                            throw java.net.SocketTimeoutException("read timed out while gateway committing")
                        } else {
                            // Async gateway finished materializing full file before attempt 1 arrived
                            files[rel] = payload.copyOf()
                            Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                                .code(412).message("Precondition Failed").body(ByteArray(0).toResponseBody()).build()
                        }
                    }
                    "PROPFIND" -> {
                        val stored = files[rel]
                        if (stored == null) {
                            Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                                .code(404).message("Not Found").body(ByteArray(0).toResponseBody()).build()
                        } else {
                            val xml = """<?xml version="1.0"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>/dav/$rel</d:href><d:propstat><d:prop><d:resourcetype/><d:getcontentlength>${stored.size}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                            Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                                .code(207).message("Multi-Status").body(xml.toResponseBody()).build()
                        }
                    }
                    else -> Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                        .code(405).message("Method Not Allowed").body(ByteArray(0).toResponseBody()).build()
                }
            }
            val entity = CloudEntity("d412a", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
            val client = WebDAVClientImpl(
                entity = entity,
                extra = WebDAVExtra(insecure = false),
                retryPolicy = WebDavRetryPolicy(transientDelaysMs = longArrayOf(10L, 10L), jitterUnitRandom = { 0.0 }, sleeper = {}),
                uploadPacer = UploadPacer(sleeper = {}),
                logger = { logs += it },
                partialConfirmDelaysMs = longArrayOf(),
                sizeCheckDelaysMs = longArrayOf(),
                circuitBreaker = WebDavCircuitBreaker(tripThreshold = 10, sleeper = {}),
            )
            client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
            val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
            field.isAccessible = true
            @Suppress("UNCHECKED_CAST")
            (field.get(client) as MutableSet<String>).add(dir)

            val tmp = File(Files.createTempDirectory("d412a").toFile().apply { deleteOnExit() }, "part.aai").apply {
                writeBytes(payload)
                deleteOnExit()
            }
            client.uploadNewFileStrict(
                tmp,
                dir,
                SnapshotRemoteStore.UploadOptions(skipInitialExistsCheck = true, ownedUnreferencedTarget = true),
            )
            assertEquals(2, putHits.get())
            assertTrue("Expected delayed-412 acceptance log, got $logs", logs.any { "PUT accepted after delayed HTTP 412" in it })
        }

        // Scenario B: attempt 0 stalls mid-write, immediate probe sees 404, delayed partial materializes ->
        // attempt 1 gets HTTP 412 -> cleans owned partial -> attempt 2 succeeds!
        run {
            val files = linkedMapOf<String, ByteArray>()
            val putHits = AtomicInteger(0)
            val deleteHits = AtomicInteger(0)
            val interceptor = Interceptor { chain ->
                val req = chain.request()
                val rel = req.url.encodedPath.removePrefix("/dav").trim('/')
                when (req.method) {
                    "PUT" -> {
                        when (putHits.incrementAndGet()) {
                            1 -> throw java.net.SocketTimeoutException("mid-stream stall")
                            2 -> {
                                files[rel] = ByteArray(1024) // delayed partial
                                Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                                    .code(412).message("Precondition Failed").body(ByteArray(0).toResponseBody()).build()
                            }
                            else -> {
                                val buf = Buffer()
                                req.body?.writeTo(buf)
                                files[rel] = buf.readByteArray()
                                Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                                    .code(201).message("Created").body(ByteArray(0).toResponseBody()).build()
                            }
                        }
                    }
                    "DELETE" -> {
                        deleteHits.incrementAndGet()
                        files.remove(rel)
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                            .code(204).message("No Content").body(ByteArray(0).toResponseBody()).build()
                    }
                    "PROPFIND" -> {
                        val stored = files[rel]
                        if (stored == null) {
                            Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                                .code(404).message("Not Found").body(ByteArray(0).toResponseBody()).build()
                        } else {
                            val xml = """<?xml version="1.0"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>/dav/$rel</d:href><d:propstat><d:prop><d:resourcetype/><d:getcontentlength>${stored.size}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                            Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                                .code(207).message("Multi-Status").body(xml.toResponseBody()).build()
                        }
                    }
                    else -> Response.Builder().request(req).protocol(Protocol.HTTP_1_1)
                        .code(405).message("Method Not Allowed").body(ByteArray(0).toResponseBody()).build()
                }
            }
            val entity = CloudEntity("d412b", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
            val client = WebDAVClientImpl(
                entity = entity,
                extra = WebDAVExtra(insecure = false),
                retryPolicy = WebDavRetryPolicy(transientDelaysMs = longArrayOf(10L, 10L, 10L), jitterUnitRandom = { 0.0 }, sleeper = {}),
                uploadPacer = UploadPacer(sleeper = {}),
                logger = {},
                partialConfirmDelaysMs = longArrayOf(),
                sizeCheckDelaysMs = longArrayOf(),
                circuitBreaker = WebDavCircuitBreaker(tripThreshold = 10, sleeper = {}),
            )
            client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
            val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
            field.isAccessible = true
            @Suppress("UNCHECKED_CAST")
            (field.get(client) as MutableSet<String>).add(dir)

            val tmp = File(Files.createTempDirectory("d412b").toFile().apply { deleteOnExit() }, "part.aai").apply {
                writeBytes(payload)
                deleteOnExit()
            }
            client.uploadNewFileStrict(
                tmp,
                dir,
                SnapshotRemoteStore.UploadOptions(skipInitialExistsCheck = true, ownedUnreferencedTarget = true),
            )
            assertEquals(3, putHits.get())
            assertEquals("Must clean delayed partial before retry", 1, deleteHits.get())
        }
    }

    @Test
    fun countingFileRequestBodyIncludesFailedBlockedCallDurationInStageCounters() {
        val tmp = File(Files.createTempDirectory("counting-stage-err").toFile().apply { deleteOnExit() }, "part.bin").apply {
            writeBytes(ByteArray(32 * 1024) { 1 })
            deleteOnExit()
        }
        val fakeClockNs = AtomicLong(1_000_000_000L)
        val body = com.xayah.core.network.io.CountingFileRequestBody(
            file = tmp,
            contentType = null,
            clockNs = { fakeClockNs.get() },
            onProgress = { _, _ -> },
        )
        val sink = object : ForwardingSink(Buffer()) {
            override fun write(source: Buffer, byteCount: Long) {
                fakeClockNs.addAndGet(90_000_000_000L) // blocked 90s on first chunk then aborted
                throw java.net.SocketException("Socket closed")
            }
        }.buffer()
        assertThrows(java.net.SocketException::class.java) {
            body.writeTo(sink)
        }
        assertEquals(com.xayah.core.network.io.CountingFileRequestBody.STAGE_SINK_WRITE, body.activeStage)
        assertEquals("Blocked sinkWrite duration must be recorded even when it throws", 90_000L, body.socketWriteMs)
    }

    @Test
    fun circuitBreakerRejectsStaleConcurrentWaiterAcrossNewOpenGeneration() {
        val nowMs = AtomicLong(1_000L)
        val waiterEnteredSleep = java.util.concurrent.CountDownLatch(1)
        val releaseWaiter = java.util.concurrent.CountDownLatch(1)
        val staleWaiterSleeps = AtomicInteger(0)
        val probeCalls = AtomicInteger(0)
        val errors = CopyOnWriteArrayList<Throwable>()

        val breaker = WebDavCircuitBreaker(
            tripThreshold = 1,
            cooldownScheduleMs = longArrayOf(300_000L),
            maxCooldownCycles = 2,
            clockMs = { nowMs.get() },
            sleeper = { ms ->
                if (Thread.currentThread().name == "stale-waiter") {
                    val count = staleWaiterSleeps.incrementAndGet()
                    if (count == 1) {
                        waiterEnteredSleep.countDown()
                        assertTrue(releaseWaiter.await(5, java.util.concurrent.TimeUnit.SECONDS))
                    } else {
                        nowMs.addAndGet(ms)
                    }
                } else {
                    nowMs.addAndGet(ms)
                }
            },
        )
        assertTrue(breaker.onRateLimitHit(429)) // generation 1 OPEN

        val staleWaiter = Thread({
            runCatching {
                breaker.beforeDataUpload(probe = { probeCalls.incrementAndGet() })
            }.onFailure { errors += it }
        }, "stale-waiter")
        staleWaiter.start()
        assertTrue(waiterEnteredSleep.await(5, java.util.concurrent.TimeUnit.SECONDS))

        // While staleWaiter is sleeping on generation 1, another caller completes generation 1 -> CLOSED,
        // and immediately trips generation 2 (OPEN with fresh 300s cooldown).
        breaker.beforeDataUpload(probe = { probeCalls.incrementAndGet() })
        assertEquals(WebDavCircuitBreaker.State.CLOSED, breaker.snapshot().state)
        assertTrue(breaker.onRateLimitHit(429)) // generation 2 OPEN!
        assertEquals(WebDavCircuitBreaker.State.OPEN, breaker.snapshot().state)

        // Release staleWaiter from its generation 1 sleep: it MUST NOT bypass generation 2's cooldown;
        // it must re-loop and sleep for generation 2 before probing.
        releaseWaiter.countDown()
        staleWaiter.join(5_000L)
        assertTrue("Unexpected errors: $errors", errors.isEmpty())
        assertEquals("Stale waiter must sleep again for generation 2 before probing", 2, staleWaiterSleeps.get())
        assertEquals(2, probeCalls.get())
        assertEquals(WebDavCircuitBreaker.State.CLOSED, breaker.snapshot().state)
    }

    @Test
    fun circuitBreakerRollsBackHalfOpenWhenOnStatusThrowsCancellation() {
        var nowMs = 1_000L
        val breaker = WebDavCircuitBreaker(
            tripThreshold = 1,
            cooldownScheduleMs = longArrayOf(5_000L),
            maxCooldownCycles = 2,
            clockMs = { nowMs },
            sleeper = { ms -> nowMs += ms },
        )
        assertTrue(breaker.onRateLimitHit(429))

        val probeCalls = AtomicInteger(0)
        assertThrows(java.util.concurrent.CancellationException::class.java) {
            breaker.beforeDataUpload(
                probe = { probeCalls.incrementAndGet() },
                onStatus = { msg ->
                    if (msg.contains("HALF_OPEN")) {
                        throw java.util.concurrent.CancellationException("cancelled during HALF_OPEN status")
                    }
                },
            )
        }
        assertEquals("Probe must not run when HALF_OPEN onStatus cancels", 0, probeCalls.get())
        assertEquals(WebDavCircuitBreaker.State.OPEN, breaker.snapshot().state)
        assertEquals(0, breaker.snapshot().cooldownCyclesCompleted)

        // Subsequent caller must NOT deadlock on probeInFlight=true and must cleanly probe & close
        breaker.beforeDataUpload(probe = { probeCalls.incrementAndGet() })
        assertEquals(1, probeCalls.get())
        assertEquals(WebDavCircuitBreaker.State.CLOSED, breaker.snapshot().state)
    }

    @Test
    fun circuitBreakerPropagatesClosedByInterruptExceptionWithoutConsumingCycle() {
        var nowMs = 1_000L
        val breaker = WebDavCircuitBreaker(
            tripThreshold = 1,
            cooldownScheduleMs = longArrayOf(5_000L),
            maxCooldownCycles = 1,
            clockMs = { nowMs },
            sleeper = { ms -> nowMs += ms },
        )
        assertTrue(breaker.onRateLimitHit(429))

        try {
            assertThrows(java.nio.channels.ClosedByInterruptException::class.java) {
                breaker.beforeDataUpload(probe = { throw java.nio.channels.ClosedByInterruptException() })
            }
            assertTrue("ClosedByInterruptException must preserve thread interrupt flag", Thread.currentThread().isInterrupted)
        } finally {
            Thread.interrupted()
        }
        assertEquals(WebDavCircuitBreaker.State.OPEN, breaker.snapshot().state)
        assertEquals("Interrupt must not consume cooldown cycle", 0, breaker.snapshot().cooldownCyclesCompleted)

        // Next caller can still recover cleanly instead of throwing WebDavCircuitOpenException
        breaker.beforeDataUpload(probe = {})
        assertEquals(WebDavCircuitBreaker.State.CLOSED, breaker.snapshot().state)
    }

    @Test
    fun circuitBreakerStaleProbeFailureDoesNotReopenClosedBreaker() {
        var nowMs = 1_000L
        val probeEntered = java.util.concurrent.CountDownLatch(1)
        val releaseProbe = java.util.concurrent.CountDownLatch(1)
        val errors = CopyOnWriteArrayList<Throwable>()

        val breaker = WebDavCircuitBreaker(
            tripThreshold = 1,
            cooldownScheduleMs = longArrayOf(5_000L),
            maxCooldownCycles = 2,
            clockMs = { nowMs },
            sleeper = { ms -> nowMs += ms },
        )
        assertTrue(breaker.onRateLimitHit(429))

        val prober = Thread {
            runCatching {
                breaker.beforeDataUpload(probe = {
                    probeEntered.countDown()
                    assertTrue(releaseProbe.await(5, java.util.concurrent.TimeUnit.SECONDS))
                    throw java.io.IOException("stale probe IO error")
                })
            }.onFailure { errors += it }
        }
        prober.start()
        assertTrue(probeEntered.await(5, java.util.concurrent.TimeUnit.SECONDS))

        // Concurrent onSuccess closes the breaker while stale probe is in-flight
        breaker.onSuccess()
        assertEquals(WebDavCircuitBreaker.State.CLOSED, breaker.snapshot().state)

        releaseProbe.countDown()
        prober.join(5_000L)
        assertTrue("Unexpected errors: $errors", errors.isEmpty())
        assertEquals("Stale probe failure must NOT flip CLOSED breaker back to OPEN", WebDavCircuitBreaker.State.CLOSED, breaker.snapshot().state)
        assertEquals(0, breaker.snapshot().cooldownCyclesCompleted)
    }

    @Test
    fun delayed412LostResponseAcceptanceUsesPriorAttemptDurationForPacer() {
        val dir = "backup/objects/delayed412_pacer"
        val payload = ByteArray(3 * 1024 * 1024) { (it % 251).toByte() } // 3 MiB >= MIN_SAMPLE_BYTES (2 MiB)
        val putHits = AtomicInteger(0)
        val propfindHits = AtomicInteger(0)
        val interceptor = Interceptor { chain ->
            val req = chain.request()
            when (req.method) {
                "PUT" -> {
                    val hit = putHits.incrementAndGet()
                    if (hit == 1) {
                        val sink = Buffer()
                        req.body!!.writeTo(sink)
                        // Simulate ~1.2s real upload (~2.5 MiB/s), then drop response
                        Thread.sleep(1_200L)
                        throw java.io.EOFException("unexpected end of stream after full upload")
                    } else {
                        // Simulate fast 412 rejection (~5ms) once async gateway materializes file
                        Response.Builder()
                            .request(req)
                            .protocol(Protocol.HTTP_1_1)
                            .code(412)
                            .message("Precondition Failed")
                            .body("".toResponseBody(null))
                            .build()
                    }
                }
                "PROPFIND" -> {
                    val hit = propfindHits.incrementAndGet()
                    if (hit == 1) {
                        Response.Builder()
                            .request(req)
                            .protocol(Protocol.HTTP_1_1)
                            .code(404)
                            .message("Not Found")
                            .body("".toResponseBody(null))
                            .build()
                    } else {
                        val xml = """<?xml version="1.0" encoding="utf-8"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>${req.url.encodedPath}</d:href><d:propstat><d:prop><d:getcontentlength>${payload.size}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                        Response.Builder()
                            .request(req)
                            .protocol(Protocol.HTTP_1_1)
                            .code(207)
                            .message("Multi-Status")
                            .body(xml.toResponseBody(null))
                            .build()
                    }
                }
                else -> error("Unexpected method ${req.method}")
            }
        }
        val pacer = UploadPacer(sleeper = {})
        val entity = CloudEntity("d412p", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = WebDavRetryPolicy(transientDelaysMs = longArrayOf(0L, 0L, 0L), jitterUnitRandom = { 0.0 }, sleeper = {}),
            uploadPacer = pacer,
            logger = {},
            partialConfirmDelaysMs = longArrayOf(),
            sizeCheckDelaysMs = longArrayOf(),
            circuitBreaker = WebDavCircuitBreaker(tripThreshold = 10, sleeper = {}),
        )
        client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
        val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
        field.isAccessible = true
        @Suppress("UNCHECKED_CAST")
        (field.get(client) as MutableSet<String>).add(dir)

        val tmp = File(Files.createTempDirectory("d412-pacer").toFile().apply { deleteOnExit() }, "part.aai").apply {
            writeBytes(payload)
            deleteOnExit()
        }
        client.uploadNewFileStrict(
            tmp,
            dir,
            SnapshotRemoteStore.UploadOptions(skipInitialExistsCheck = true, ownedUnreferencedTarget = true),
        )
        assertEquals(2, putHits.get())
        val observed = pacer.snapshot().lastObservedBytesPerSec
        assertTrue(
            "observedBytesPerSec must reflect ~1.2s attempt 1 (~2.5 MiB/s), NOT fast 412 rejection; got $observed",
            observed in 1L..(5L * 1024L * 1024L),
        )
    }

    @Test
    fun repeatedStallAbortProbePropagatesClosedByInterruptException() {
        val dir = "backup/objects/stall_interrupt"
        val payload = ByteArray(1024 * 1024) { (it % 251).toByte() } // 1 MiB
        val putHits = AtomicInteger(0)
        val interceptor = Interceptor { chain ->
            val req = chain.request()
            when (req.method) {
                "PUT" -> {
                    putHits.incrementAndGet()
                    // Write 512 KiB into a forwarding sink, then reset mid-stream
                    val partialSink = object : ForwardingSink(Buffer()) {
                        var total = 0L
                        override fun write(source: Buffer, byteCount: Long) {
                            if (total >= 512L * 1024L) {
                                throw java.net.SocketException("Connection reset by peer")
                            }
                            super.write(source, byteCount)
                            total += byteCount
                        }
                    }.buffer()
                    req.body!!.writeTo(partialSink)
                    error("Should have reset mid-stream")
                }
                "PROPFIND" -> {
                    if (putHits.get() >= 2) {
                        throw java.nio.channels.ClosedByInterruptException()
                    }
                    Response.Builder()
                        .request(req)
                        .protocol(Protocol.HTTP_1_1)
                        .code(404)
                        .message("Not Found")
                        .body("".toResponseBody(null))
                        .build()
                }
                else -> error("Unexpected method ${req.method}")
            }
        }
        val entity = CloudEntity("stall-int", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = WebDavRetryPolicy(transientDelaysMs = longArrayOf(0L, 0L, 0L), jitterUnitRandom = { 0.0 }, sleeper = {}),
            uploadPacer = UploadPacer(sleeper = {}),
            logger = {},
            partialConfirmDelaysMs = longArrayOf(),
            sizeCheckDelaysMs = longArrayOf(),
            circuitBreaker = WebDavCircuitBreaker(tripThreshold = 10, sleeper = {}),
        )
        client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
        val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
        field.isAccessible = true
        @Suppress("UNCHECKED_CAST")
        (field.get(client) as MutableSet<String>).add(dir)

        val tmp = File(Files.createTempDirectory("stall-int").toFile().apply { deleteOnExit() }, "part.aai").apply {
            writeBytes(payload)
            deleteOnExit()
        }
        try {
            assertThrows(java.nio.channels.ClosedByInterruptException::class.java) {
                client.uploadNewFileStrict(
                    tmp,
                    dir,
                    SnapshotRemoteStore.UploadOptions(
                        skipInitialExistsCheck = true,
                        ownedUnreferencedTarget = true,
                        abortOnRepeatedSameOffsetStall = true,
                        minMidStreamStallBytes = 256L * 1024L,
                        repeatedStallAbortThreshold = 2,
                    ),
                )
            }
            assertTrue("ClosedByInterruptException must preserve thread interrupt flag", Thread.currentThread().isInterrupted)
        } finally {
            Thread.interrupted()
        }
    }

    @Test
    fun staleHalfOpenProbeSuccessPreservesNewerOpenBreakerAndRewaits() {
        var now = 1_000L
        val gen1ProbeEntered = java.util.concurrent.CountDownLatch(1)
        val gen1ProbeRelease = java.util.concurrent.CountDownLatch(1)
        val gen1ReenteredWait = java.util.concurrent.CountDownLatch(1)
        val releaseGen1Wait = java.util.concurrent.CountDownLatch(1)
        val gen1Done = java.util.concurrent.CountDownLatch(1)
        val gen1Error = java.util.concurrent.atomic.AtomicReference<Throwable?>(null)
        val sleeperCalls = AtomicInteger(0)
        val breaker = WebDavCircuitBreaker(
            tripThreshold = 1,
            cooldownScheduleMs = longArrayOf(10_000L, 20_000L),
            maxCooldownCycles = 2,
            clockMs = { now },
            sleeper = { _ ->
                if (sleeperCalls.incrementAndGet() >= 2) {
                    gen1ReenteredWait.countDown()
                    releaseGen1Wait.await(5, java.util.concurrent.TimeUnit.SECONDS)
                }
            },
        )
        assertTrue(breaker.onRateLimitHit(429)) // gen 1 OPEN
        val t1 = Thread {
            try {
                breaker.beforeDataUpload(
                    probe = {
                        gen1ProbeEntered.countDown()
                        gen1ProbeRelease.await(5, java.util.concurrent.TimeUnit.SECONDS)
                    },
                )
            } catch (t: Throwable) {
                gen1Error.set(t)
            } finally {
                gen1Done.countDown()
            }
        }
        t1.start()
        assertTrue(gen1ProbeEntered.await(5, java.util.concurrent.TimeUnit.SECONDS))

        // External success closes gen 1, then a fresh signal opens gen 2
        breaker.onSuccess()
        assertTrue(breaker.onRateLimitHit(429)) // gen 2 OPEN (openUntilMs = 11_000)
        assertEquals(WebDavCircuitBreaker.State.OPEN, breaker.snapshot().state)

        // Release stale gen-1 probe so it returns normally
        gen1ProbeRelease.countDown()
        assertTrue(
            "Stale probe success must NOT close newer OPEN gen 2; thread must re-enter cooldown wait",
            gen1ReenteredWait.await(5, java.util.concurrent.TimeUnit.SECONDS),
        )
        assertEquals(WebDavCircuitBreaker.State.OPEN, breaker.snapshot().state)

        // Now close gen 2 and unblock t1
        breaker.onSuccess()
        releaseGen1Wait.countDown()
        assertTrue(gen1Done.await(5, java.util.concurrent.TimeUnit.SECONDS))
        assertNull(gen1Error.get())
    }

    @Test
    fun staleHalfOpenProbeFailureDoesNotBypassActiveNewerHalfOpenProbe() {
        val gen1ProbeEntered = java.util.concurrent.CountDownLatch(1)
        val gen1ProbeRelease = java.util.concurrent.CountDownLatch(1)
        val gen2ProbeEntered = java.util.concurrent.CountDownLatch(1)
        val gen2ProbeRelease = java.util.concurrent.CountDownLatch(1)
        val t1Returned = java.util.concurrent.CountDownLatch(1)
        val t2Returned = java.util.concurrent.CountDownLatch(1)
        val err1 = java.util.concurrent.atomic.AtomicReference<Throwable?>(null)
        val err2 = java.util.concurrent.atomic.AtomicReference<Throwable?>(null)
        val breaker = WebDavCircuitBreaker(
            tripThreshold = 1,
            cooldownScheduleMs = longArrayOf(0L, 0L),
            maxCooldownCycles = 2,
            clockMs = { 0L },
            sleeper = {},
        )
        assertTrue(breaker.onRateLimitHit(429)) // gen 1
        val t1 = Thread {
            try {
                breaker.beforeDataUpload(
                    probe = {
                        gen1ProbeEntered.countDown()
                        gen1ProbeRelease.await(5, java.util.concurrent.TimeUnit.SECONDS)
                        throw java.io.IOException("stale gen 1 probe failed")
                    },
                )
            } catch (t: Throwable) {
                err1.set(t)
            } finally {
                t1Returned.countDown()
            }
        }
        t1.start()
        assertTrue(gen1ProbeEntered.await(5, java.util.concurrent.TimeUnit.SECONDS))

        // Reset gen 1, trip gen 2, and let t2 claim gen 2 HALF_OPEN probe
        breaker.onSuccess()
        assertTrue(breaker.onRateLimitHit(429)) // gen 2
        val t2 = Thread {
            try {
                breaker.beforeDataUpload(
                    probe = {
                        gen2ProbeEntered.countDown()
                        gen2ProbeRelease.await(5, java.util.concurrent.TimeUnit.SECONDS)
                    },
                )
            } catch (t: Throwable) {
                err2.set(t)
            } finally {
                t2Returned.countDown()
            }
        }
        t2.start()
        assertTrue(gen2ProbeEntered.await(5, java.util.concurrent.TimeUnit.SECONDS))
        assertEquals(WebDavCircuitBreaker.State.HALF_OPEN, breaker.snapshot().state)

        // Release stale gen-1 probe to fail while gen-2 probe is STILL in flight
        gen1ProbeRelease.countDown()
        assertFalse(
            "Stale gen-1 probe failure must wait for active gen-2 HALF_OPEN probe instead of returning early",
            t1Returned.await(200, java.util.concurrent.TimeUnit.MILLISECONDS),
        )
        assertEquals(WebDavCircuitBreaker.State.HALF_OPEN, breaker.snapshot().state)

        // Complete gen-2 probe -> both threads should now succeed and return
        gen2ProbeRelease.countDown()
        assertTrue(t2Returned.await(5, java.util.concurrent.TimeUnit.SECONDS))
        assertTrue(t1Returned.await(5, java.util.concurrent.TimeUnit.SECONDS))
        assertNull(err1.get())
        assertNull(err2.get())
        assertEquals(WebDavCircuitBreaker.State.CLOSED, breaker.snapshot().state)
    }

    @Test
    fun delayedPriorAttemptMaterializationOnNon412ServerErrorAcceptsAndPreservesPacer() {
        val dir = "backup/objects/delayed_502"
        val payload = ByteArray(2 * 1024 * 1024) { (it % 251).toByte() } // 2 MiB
        val putHits = AtomicInteger(0)
        val propfindHits = AtomicInteger(0)
        val interceptor = Interceptor { chain ->
            val req = chain.request()
            when (req.method) {
                "PUT" -> {
                    val hit = putHits.incrementAndGet()
                    if (hit == 1) {
                        val sink = Buffer()
                        req.body!!.writeTo(sink)
                        Thread.sleep(600L) // ~3.3 MiB/s realistic attempt 0 duration
                        throw java.net.SocketTimeoutException("Read timed out waiting for commit")
                    } else {
                        // Retry immediately fails with HTTP 502 (0 bytes written) after gateway materialized attempt 0
                        Response.Builder()
                            .request(req)
                            .protocol(Protocol.HTTP_1_1)
                            .code(502)
                            .message("Bad Gateway")
                            .body("".toResponseBody(null))
                            .build()
                    }
                }
                "PROPFIND" -> {
                    val pHit = propfindHits.incrementAndGet()
                    if (pHit == 1) {
                        // After attempt 0 timeout: not yet materialized
                        Response.Builder()
                            .request(req)
                            .protocol(Protocol.HTTP_1_1)
                            .code(404)
                            .message("Not Found")
                            .body("".toResponseBody(null))
                            .build()
                    } else {
                        // On attempt 1 (HTTP 502): attempt 0 has materialized at full size
                        val xml = """<?xml version="1.0" encoding="utf-8"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>${req.url.encodedPath}</d:href><d:propstat><d:prop><d:getcontentlength>${payload.size}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                        Response.Builder()
                            .request(req)
                            .protocol(Protocol.HTTP_1_1)
                            .code(207)
                            .message("Multi-Status")
                            .body(xml.toResponseBody(null))
                            .build()
                    }
                }
                else -> error("Unexpected method ${req.method}")
            }
        }
        val pacer = UploadPacer(sleeper = {})
        val breaker = WebDavCircuitBreaker(tripThreshold = 10, sleeper = {})
        val entity = CloudEntity("d502", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = WebDavRetryPolicy(transientDelaysMs = longArrayOf(0L, 0L, 0L), jitterUnitRandom = { 0.0 }, sleeper = {}),
            uploadPacer = pacer,
            logger = {},
            partialConfirmDelaysMs = longArrayOf(),
            sizeCheckDelaysMs = longArrayOf(),
            circuitBreaker = breaker,
        )
        client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
        val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
        field.isAccessible = true
        @Suppress("UNCHECKED_CAST")
        (field.get(client) as MutableSet<String>).add(dir)

        val tmp = File(Files.createTempDirectory("d502").toFile().apply { deleteOnExit() }, "part.aai").apply {
            writeBytes(payload)
            deleteOnExit()
        }
        client.uploadNewFileStrict(
            tmp,
            dir,
            SnapshotRemoteStore.UploadOptions(skipInitialExistsCheck = true, ownedUnreferencedTarget = true),
        )
        assertEquals(2, putHits.get())
        assertEquals(3, propfindHits.get())
        assertEquals(WebDavCircuitBreaker.State.CLOSED, breaker.snapshot().state)
        assertEquals(0, breaker.snapshot().consecutiveSignals)
        val observed = pacer.snapshot().lastObservedBytesPerSec
        assertTrue(
            "observedBytesPerSec must reflect ~600ms attempt 0 (~3.3 MiB/s), got $observed",
            observed in 1L..(10L * 1024L * 1024L),
        )
    }

    @Test
    fun partialRemoteFileExceptionResetsSameOffsetStallCounter() {
        val dir = "backup/objects/partial_reset_stall"
        val payload = ByteArray(1024 * 1024) { (it % 251).toByte() } // 1 MiB
        val putHits = AtomicInteger(0)
        val deleteHits = AtomicInteger(0)
        val interceptor = Interceptor { chain ->
            val req = chain.request()
            when (req.method) {
                "PUT" -> {
                    when (val hit = putHits.incrementAndGet()) {
                        1, 3 -> {
                            // Mid-stream stall at 512 KiB
                            val partialSink = object : ForwardingSink(Buffer()) {
                                var total = 0L
                                override fun write(source: Buffer, byteCount: Long) {
                                    if (total >= 512L * 1024L) {
                                        throw java.net.SocketException("Connection reset by peer")
                                    }
                                    super.write(source, byteCount)
                                    total += byteCount
                                }
                            }.buffer()
                            req.body!!.writeTo(partialSink)
                            error("Should have reset mid-stream at hit $hit")
                        }
                        2, 4 -> {
                            req.body!!.writeTo(Buffer())
                            Response.Builder()
                                .request(req)
                                .protocol(Protocol.HTTP_1_1)
                                .code(201)
                                .message("Created")
                                .body("".toResponseBody(null))
                                .build()
                        }
                        else -> error("Unexpected PUT hit $hit")
                    }
                }
                "PROPFIND" -> {
                    val sizeResp = when (putHits.get()) {
                        2 -> if (deleteHits.get() == 0) payload.size - 1024 else -1 // 2xx truncated, then absent after DELETE
                        4 -> payload.size
                        else -> -1
                    }
                    if (sizeResp < 0) {
                        Response.Builder()
                            .request(req)
                            .protocol(Protocol.HTTP_1_1)
                            .code(404)
                            .message("Not Found")
                            .body("".toResponseBody(null))
                            .build()
                    } else {
                        val xml = """<?xml version="1.0" encoding="utf-8"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>${req.url.encodedPath}</d:href><d:propstat><d:prop><d:getcontentlength>$sizeResp</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                        Response.Builder()
                            .request(req)
                            .protocol(Protocol.HTTP_1_1)
                            .code(207)
                            .message("Multi-Status")
                            .body(xml.toResponseBody(null))
                            .build()
                    }
                }
                "DELETE" -> {
                    deleteHits.incrementAndGet()
                    Response.Builder()
                        .request(req)
                        .protocol(Protocol.HTTP_1_1)
                        .code(204)
                        .message("No Content")
                        .body("".toResponseBody(null))
                        .build()
                }
                else -> error("Unexpected method ${req.method}")
            }
        }
        val entity = CloudEntity("partial-rst", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = WebDavRetryPolicy(transientDelaysMs = longArrayOf(0L, 0L, 0L, 0L), jitterUnitRandom = { 0.0 }, sleeper = {}),
            uploadPacer = UploadPacer(sleeper = {}),
            logger = {},
            partialConfirmDelaysMs = longArrayOf(),
            sizeCheckDelaysMs = longArrayOf(),
            circuitBreaker = WebDavCircuitBreaker(tripThreshold = 10, sleeper = {}),
        )
        client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
        val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
        field.isAccessible = true
        @Suppress("UNCHECKED_CAST")
        (field.get(client) as MutableSet<String>).add(dir)

        val tmp = File(Files.createTempDirectory("partial-rst").toFile().apply { deleteOnExit() }, "part.aai").apply {
            writeBytes(payload)
            deleteOnExit()
        }
        // Hit 1 stalls -> Hit 2 writes full but 2xx-truncated -> Hit 3 stalls (must NOT abort as repeatCount=2!) -> Hit 4 succeeds
        client.uploadNewFileStrict(
            tmp,
            dir,
            SnapshotRemoteStore.UploadOptions(
                skipInitialExistsCheck = true,
                ownedUnreferencedTarget = true,
                abortOnRepeatedSameOffsetStall = true,
                minMidStreamStallBytes = 256L * 1024L,
                repeatedStallAbortThreshold = 2,
            ),
        )
        assertEquals(4, putHits.get())
        assertEquals(1, deleteHits.get())
    }

    @Test
    fun uploadEncodesSpecialFilenameCharactersForPutAndPostUploadSizeCheck() {
        val payload = "hello webdav".toByteArray()
        val tmpDir = Files.createTempDirectory("upload-encode").toFile().apply { deleteOnExit() }
        val srcFile = File(tmpDir, "app #1?.tar").apply {
            writeBytes(payload)
            deleteOnExit()
        }
        var putUrl: String? = null
        var propfindUrl: String? = null
        val interceptor = Interceptor { chain ->
            val req = chain.request()
            when (req.method) {
                "PUT" -> {
                    putUrl = req.url.toString()
                    req.body!!.writeTo(Buffer())
                    Response.Builder()
                        .request(req)
                        .protocol(Protocol.HTTP_1_1)
                        .code(201)
                        .message("Created")
                        .body("".toResponseBody(null))
                        .build()
                }
                "PROPFIND" -> {
                    propfindUrl = req.url.toString()
                    val xml = """<?xml version="1.0" encoding="utf-8"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>${req.url.encodedPath}</d:href><d:propstat><d:prop><d:getcontentlength>${payload.size}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                    Response.Builder()
                        .request(req)
                        .protocol(Protocol.HTTP_1_1)
                        .code(207)
                        .message("Multi-Status")
                        .body(xml.toResponseBody(null))
                        .build()
                }
                else -> error("Unexpected method ${req.method}")
            }
        }
        val entity = CloudEntity("enc", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = WebDavRetryPolicy(transientDelaysMs = longArrayOf(0L), jitterUnitRandom = { 0.0 }, sleeper = {}),
            uploadPacer = UploadPacer(sleeper = {}),
            logger = {},
            partialConfirmDelaysMs = longArrayOf(),
            sizeCheckDelaysMs = longArrayOf(),
            circuitBreaker = WebDavCircuitBreaker(tripThreshold = 10, sleeper = {}),
        )
        client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
        client.upload(srcFile.absolutePath, "backup/dir") { _, _ -> }
        assertEquals("http://127.0.0.1:5244/dav/backup/dir/app%20%231%3F.tar", putUrl)
        assertTrue(client.existsStrict("backup/dir/app #1?.tar"))
        assertEquals(putUrl, propfindUrl)
    }

    @Test
    fun retryPartialWriteWithFullRemoteFileCleansOwnedFileAndRetries() {
        val dir = "backup/objects/retry_partial_full"
        val payload = ByteArray(1024 * 1024) { (it % 251).toByte() } // 1 MiB
        val putHits = AtomicInteger(0)
        val deleteHits = AtomicInteger(0)
        var remoteMaterialized = false
        val interceptor = Interceptor { chain ->
            val req = chain.request()
            when (req.method) {
                "PUT" -> {
                    when (val hit = putHits.incrementAndGet()) {
                        1 -> {
                            // Attempt 0 fails mid-stream -> priorAttemptEligibleForLostResponse = false
                            val partialSink = object : ForwardingSink(Buffer()) {
                                var total = 0L
                                override fun write(source: Buffer, byteCount: Long) {
                                    if (total >= 256L * 1024L) {
                                        throw java.net.SocketException("Connection reset by peer")
                                    }
                                    super.write(source, byteCount)
                                    total += byteCount
                                }
                            }.buffer()
                            req.body!!.writeTo(partialSink)
                            error("Should have reset")
                        }
                        2 -> {
                            // Attempt 1 writes 256 KiB and fails, while gateway now reports full size from async lag
                            remoteMaterialized = true
                            val partialSink = object : ForwardingSink(Buffer()) {
                                var total = 0L
                                override fun write(source: Buffer, byteCount: Long) {
                                    if (total >= 256L * 1024L) {
                                        throw java.net.SocketException("Connection reset by peer")
                                    }
                                    super.write(source, byteCount)
                                    total += byteCount
                                }
                            }.buffer()
                            req.body!!.writeTo(partialSink)
                            error("Should have reset")
                        }
                        3 -> {
                            // Attempt 2 succeeds after full-size owned cleanup
                            req.body!!.writeTo(Buffer())
                            remoteMaterialized = true
                            Response.Builder()
                                .request(req)
                                .protocol(Protocol.HTTP_1_1)
                                .code(201)
                                .message("Created")
                                .body("".toResponseBody(null))
                                .build()
                        }
                        else -> error("Unexpected PUT hit $hit")
                    }
                }
                "PROPFIND" -> {
                    if (!remoteMaterialized) {
                        Response.Builder()
                            .request(req)
                            .protocol(Protocol.HTTP_1_1)
                            .code(404)
                            .message("Not Found")
                            .body("".toResponseBody(null))
                            .build()
                    } else {
                        val xml = """<?xml version="1.0" encoding="utf-8"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>${req.url.encodedPath}</d:href><d:propstat><d:prop><d:getcontentlength>${payload.size}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                        Response.Builder()
                            .request(req)
                            .protocol(Protocol.HTTP_1_1)
                            .code(207)
                            .message("Multi-Status")
                            .body(xml.toResponseBody(null))
                            .build()
                    }
                }
                "DELETE" -> {
                    deleteHits.incrementAndGet()
                    remoteMaterialized = false
                    Response.Builder()
                        .request(req)
                        .protocol(Protocol.HTTP_1_1)
                        .code(204)
                        .message("No Content")
                        .body("".toResponseBody(null))
                        .build()
                }
                else -> error("Unexpected method ${req.method}")
            }
        }
        val entity = CloudEntity("rpf", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = WebDavRetryPolicy(transientDelaysMs = longArrayOf(0L, 0L, 0L), jitterUnitRandom = { 0.0 }, sleeper = {}),
            uploadPacer = UploadPacer(sleeper = {}),
            logger = {},
            partialConfirmDelaysMs = longArrayOf(),
            sizeCheckDelaysMs = longArrayOf(),
            circuitBreaker = WebDavCircuitBreaker(tripThreshold = 10, sleeper = {}),
        )
        client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
        val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
        field.isAccessible = true
        @Suppress("UNCHECKED_CAST")
        (field.get(client) as MutableSet<String>).add(dir)

        val tmp = File(Files.createTempDirectory("rpf").toFile().apply { deleteOnExit() }, "part.aai").apply {
            writeBytes(payload)
            deleteOnExit()
        }
        client.uploadNewFileStrict(
            tmp,
            dir,
            SnapshotRemoteStore.UploadOptions(skipInitialExistsCheck = true, ownedUnreferencedTarget = true),
        )
        assertEquals(3, putHits.get())
        assertEquals(1, deleteHits.get())
    }

    @Test
    fun zeroByteTransientRetryPreservesPriorAttemptDelayedMaterializationEligibility() {
        val dir = "backup/objects/obj_zero_byte_delay"
        val payload = ByteArray(512 * 1024) { (it % 199).toByte() }
        val putHits = AtomicInteger(0)
        val deleteHits = AtomicInteger(0)
        val remoteMaterialized = AtomicBoolean(false)

        val interceptor = Interceptor { chain ->
            val req = chain.request()
            when (req.method) {
                "PUT" -> {
                    when (val hit = putHits.incrementAndGet()) {
                        1 -> {
                            // Attempt 0 completes full upload and flushes, then drops response; gateway hasn't materialized yet
                            req.body!!.writeTo(Buffer())
                            throw java.io.EOFException("lost response after full upload")
                        }
                        2 -> {
                            // Attempt 1 fails immediately with 0 bytes written (e.g., transient 502 while gateway is busy)
                            Response.Builder()
                                .request(req)
                                .protocol(Protocol.HTTP_1_1)
                                .code(502)
                                .message("Bad Gateway")
                                .body("".toResponseBody(null))
                                .build()
                        }
                        3 -> {
                            // Attempt 0 finishes materializing before Attempt 2 arrives -> gateway returns HTTP 412
                            remoteMaterialized.set(true)
                            Response.Builder()
                                .request(req)
                                .protocol(Protocol.HTTP_1_1)
                                .code(412)
                                .message("Precondition Failed")
                                .body("".toResponseBody(null))
                                .build()
                        }
                        else -> error("Unexpected PUT hit $hit")
                    }
                }
                "PROPFIND" -> {
                    if (!remoteMaterialized.get()) {
                        Response.Builder()
                            .request(req)
                            .protocol(Protocol.HTTP_1_1)
                            .code(404)
                            .message("Not Found")
                            .body("".toResponseBody(null))
                            .build()
                    } else {
                        val xml = """<?xml version="1.0" encoding="utf-8"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>${req.url.encodedPath}</d:href><d:propstat><d:prop><d:getcontentlength>${payload.size}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                        Response.Builder()
                            .request(req)
                            .protocol(Protocol.HTTP_1_1)
                            .code(207)
                            .message("Multi-Status")
                            .body(xml.toResponseBody(null))
                            .build()
                    }
                }
                "DELETE" -> {
                    deleteHits.incrementAndGet()
                    remoteMaterialized.set(false)
                    Response.Builder()
                        .request(req)
                        .protocol(Protocol.HTTP_1_1)
                        .code(204)
                        .message("No Content")
                        .body("".toResponseBody(null))
                        .build()
                }
                else -> error("Unexpected method ${req.method}")
            }
        }
        val entity = CloudEntity("zb", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = WebDavRetryPolicy(transientDelaysMs = longArrayOf(0L, 0L, 0L), jitterUnitRandom = { 0.0 }, sleeper = {}),
            uploadPacer = UploadPacer(sleeper = {}),
            logger = {},
            partialConfirmDelaysMs = longArrayOf(),
            sizeCheckDelaysMs = longArrayOf(),
            circuitBreaker = WebDavCircuitBreaker(tripThreshold = 10, sleeper = {}),
        )
        client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
        val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
        field.isAccessible = true
        @Suppress("UNCHECKED_CAST")
        (field.get(client) as MutableSet<String>).add(dir)

        val tmp = File(Files.createTempDirectory("zb").toFile().apply { deleteOnExit() }, "part.aai").apply {
            writeBytes(payload)
            deleteOnExit()
        }
        client.uploadNewFileStrict(
            tmp,
            dir,
            SnapshotRemoteStore.UploadOptions(skipInitialExistsCheck = true, ownedUnreferencedTarget = true),
        )
        assertEquals(3, putHits.get())
        assertEquals("Valid complete remote file must be accepted without deletion", 0, deleteHits.get())
    }

    @Test
    fun writeNewBytesStreamStrictRecoversLostResponseAndDelayed412ViaExactReadBack() {
        val dir = "backup/snapshots"
        val payload = ByteArray(128 * 1024) { (it % 233).toByte() }
        val deleteHits = AtomicInteger(0)

        // Scenario A: Attempt 0 completes write, drops response, remote has identical bytes -> accepted via read-back
        run {
            val putHits = AtomicInteger(0)
            val remoteBytes = AtomicReference<ByteArray?>(null)
            val interceptor = Interceptor { chain ->
                val req = chain.request()
                when (req.method) {
                    "PUT" -> {
                        putHits.incrementAndGet()
                        val buf = Buffer()
                        req.body!!.writeTo(buf)
                        remoteBytes.set(buf.readByteArray())
                        throw java.io.EOFException("lost response on manifest stream")
                    }
                    "PROPFIND" -> {
                        val b = remoteBytes.get()
                        if (b == null) {
                            Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(404).message("Not Found").body("".toResponseBody(null)).build()
                        } else {
                            val xml = """<?xml version="1.0" encoding="utf-8"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>${req.url.encodedPath}</d:href><d:propstat><d:prop><d:getcontentlength>${b.size}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                            Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(207).message("Multi-Status").body(xml.toResponseBody(null)).build()
                        }
                    }
                    "GET" -> {
                        val b = remoteBytes.get()!!
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(200).message("OK").body(b.toResponseBody(null)).build()
                    }
                    "DELETE" -> {
                        deleteHits.incrementAndGet()
                        error("Must never delete immutable manifest stream")
                    }
                    else -> error("Unexpected method ${req.method}")
                }
            }
            val entity = CloudEntity("smA", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
            val client = WebDAVClientImpl(
                entity = entity,
                extra = WebDAVExtra(insecure = false),
                retryPolicy = WebDavRetryPolicy(transientDelaysMs = longArrayOf(0L), jitterUnitRandom = { 0.0 }, sleeper = {}),
                uploadPacer = UploadPacer(sleeper = {}),
                logger = {},
                partialConfirmDelaysMs = longArrayOf(),
                sizeCheckDelaysMs = longArrayOf(),
            )
            client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
            val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
            field.isAccessible = true
            @Suppress("UNCHECKED_CAST")
            (field.get(client) as MutableSet<String>).add(dir)

            client.writeNewBytesStreamStrict("$dir/s1.json", "application/octet-stream") { it.write(payload) }
            assertEquals(1, putHits.get())
            assertEquals(0, deleteHits.get())
        }

        // Scenario B: Attempt 0 drops response (probe initially 404), Attempt 1 gets delayed HTTP 412 with exact match -> accepted
        run {
            val putHits = AtomicInteger(0)
            val remoteBytes = AtomicReference<ByteArray?>(null)
            val materialized = AtomicBoolean(false)
            val interceptor = Interceptor { chain ->
                val req = chain.request()
                when (req.method) {
                    "PUT" -> {
                        when (putHits.incrementAndGet()) {
                            1 -> {
                                val buf = Buffer()
                                req.body!!.writeTo(buf)
                                remoteBytes.set(buf.readByteArray())
                                throw java.io.EOFException("lost response before async finalize")
                            }
                            2 -> {
                                materialized.set(true)
                                Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(412).message("Precondition Failed").body("".toResponseBody(null)).build()
                            }
                            else -> error("Unexpected PUT")
                        }
                    }
                    "PROPFIND" -> {
                        val b = if (materialized.get()) remoteBytes.get() else null
                        if (b == null) {
                            Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(404).message("Not Found").body("".toResponseBody(null)).build()
                        } else {
                            val xml = """<?xml version="1.0" encoding="utf-8"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>${req.url.encodedPath}</d:href><d:propstat><d:prop><d:getcontentlength>${b.size}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                            Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(207).message("Multi-Status").body(xml.toResponseBody(null)).build()
                        }
                    }
                    "GET" -> {
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(200).message("OK").body(remoteBytes.get()!!.toResponseBody(null)).build()
                    }
                    "DELETE" -> error("Must never delete immutable manifest stream")
                    else -> error("Unexpected method ${req.method}")
                }
            }
            val entity = CloudEntity("smB", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
            val client = WebDAVClientImpl(
                entity = entity,
                extra = WebDAVExtra(insecure = false),
                retryPolicy = WebDavRetryPolicy(transientDelaysMs = longArrayOf(0L, 0L), jitterUnitRandom = { 0.0 }, sleeper = {}),
                uploadPacer = UploadPacer(sleeper = {}),
                logger = {},
                partialConfirmDelaysMs = longArrayOf(),
                sizeCheckDelaysMs = longArrayOf(),
            )
            client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
            val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
            field.isAccessible = true
            @Suppress("UNCHECKED_CAST")
            (field.get(client) as MutableSet<String>).add(dir)

            client.writeNewBytesStreamStrict("$dir/s2.json", "application/octet-stream") { it.write(payload) }
            assertEquals(2, putHits.get())
        }

        // Scenario C: Remote bytes differ on lost response -> must throw without deleting
        run {
            val remoteBytes = AtomicReference<ByteArray?>(null)
            val interceptor = Interceptor { chain ->
                val req = chain.request()
                when (req.method) {
                    "PUT" -> {
                        val buf = Buffer()
                        req.body!!.writeTo(buf)
                        val corrupted = buf.readByteArray()
                        corrupted[corrupted.lastIndex] = (corrupted.last().toInt() xor 0xFF).toByte()
                        remoteBytes.set(corrupted)
                        throw java.io.EOFException("lost response with mismatching remote bytes")
                    }
                    "PROPFIND" -> {
                        val b = remoteBytes.get()
                        if (b == null) {
                            Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(404).message("Not Found").body("".toResponseBody(null)).build()
                        } else {
                            val xml = """<?xml version="1.0" encoding="utf-8"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>${req.url.encodedPath}</d:href><d:propstat><d:prop><d:getcontentlength>${b.size}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                            Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(207).message("Multi-Status").body(xml.toResponseBody(null)).build()
                        }
                    }
                    "GET" -> {
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(200).message("OK").body(remoteBytes.get()!!.toResponseBody(null)).build()
                    }
                    "DELETE" -> error("Must never delete immutable manifest stream")
                    else -> error("Unexpected method ${req.method}")
                }
            }
            val entity = CloudEntity("smC", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
            val client = WebDAVClientImpl(
                entity = entity,
                extra = WebDAVExtra(insecure = false),
                retryPolicy = WebDavRetryPolicy(transientDelaysMs = longArrayOf(0L), jitterUnitRandom = { 0.0 }, sleeper = {}),
                uploadPacer = UploadPacer(sleeper = {}),
                logger = {},
                partialConfirmDelaysMs = longArrayOf(),
                sizeCheckDelaysMs = longArrayOf(),
            )
            client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
            val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
            field.isAccessible = true
            @Suppress("UNCHECKED_CAST")
            (field.get(client) as MutableSet<String>).add(dir)

            assertThrows(java.io.EOFException::class.java) {
                client.writeNewBytesStreamStrict("$dir/s3.json", "application/octet-stream") { it.write(payload) }
            }
        }
    }

    @Test
    fun putNewBytesRecoversOnFinalAttemptLostResponseAndDelayed412() {
        val dir = "backup/meta"
        val text = """{"schemaVersion":2,"snapshots":{"user":"s1"}}"""

        // Final-attempt lost response (0 retries configured -> !decision.shouldRetry on attempt 0)
        run {
            val remoteBytes = AtomicReference<ByteArray?>(null)
            val interceptor = Interceptor { chain ->
                val req = chain.request()
                when (req.method) {
                    "PUT" -> {
                        val buf = Buffer()
                        req.body!!.writeTo(buf)
                        remoteBytes.set(buf.readByteArray())
                        throw java.io.EOFException("final attempt lost response")
                    }
                    "PROPFIND" -> {
                        val b = remoteBytes.get()
                        if (b == null) {
                            Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(404).message("Not Found").body("".toResponseBody(null)).build()
                        } else {
                            val xml = """<?xml version="1.0" encoding="utf-8"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>${req.url.encodedPath}</d:href><d:propstat><d:prop><d:getcontentlength>${b.size}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                            Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(207).message("Multi-Status").body(xml.toResponseBody(null)).build()
                        }
                    }
                    "GET" -> Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(200).message("OK").body(remoteBytes.get()!!.toResponseBody(null)).build()
                    else -> error("Unexpected method ${req.method}")
                }
            }
            val entity = CloudEntity("pnb1", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
            val client = WebDAVClientImpl(
                entity = entity,
                extra = WebDAVExtra(insecure = false),
                retryPolicy = WebDavRetryPolicy(transientDelaysMs = longArrayOf(), jitterUnitRandom = { 0.0 }, sleeper = {}),
                uploadPacer = UploadPacer(sleeper = {}),
                logger = {},
                partialConfirmDelaysMs = longArrayOf(),
                sizeCheckDelaysMs = longArrayOf(),
            )
            client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
            val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
            field.isAccessible = true
            @Suppress("UNCHECKED_CAST")
            (field.get(client) as MutableSet<String>).add(dir)

            client.writeNewTextStrict("$dir/final.json", text)
        }

        // Delayed HTTP 412 after prior lost response
        run {
            val putHits = AtomicInteger(0)
            val remoteBytes = AtomicReference<ByteArray?>(null)
            val materialized = AtomicBoolean(false)
            val interceptor = Interceptor { chain ->
                val req = chain.request()
                when (req.method) {
                    "PUT" -> {
                        when (putHits.incrementAndGet()) {
                            1 -> {
                                val buf = Buffer()
                                req.body!!.writeTo(buf)
                                remoteBytes.set(buf.readByteArray())
                                throw java.io.EOFException("lost response")
                            }
                            2 -> {
                                materialized.set(true)
                                Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(412).message("Precondition Failed").body("".toResponseBody(null)).build()
                            }
                            else -> error("Unexpected PUT")
                        }
                    }
                    "PROPFIND" -> {
                        val b = if (materialized.get()) remoteBytes.get() else null
                        if (b == null) {
                            Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(404).message("Not Found").body("".toResponseBody(null)).build()
                        } else {
                            val xml = """<?xml version="1.0" encoding="utf-8"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>${req.url.encodedPath}</d:href><d:propstat><d:prop><d:getcontentlength>${b.size}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                            Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(207).message("Multi-Status").body(xml.toResponseBody(null)).build()
                        }
                    }
                    "GET" -> Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(200).message("OK").body(remoteBytes.get()!!.toResponseBody(null)).build()
                    else -> error("Unexpected method ${req.method}")
                }
            }
            val entity = CloudEntity("pnb2", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
            val client = WebDAVClientImpl(
                entity = entity,
                extra = WebDAVExtra(insecure = false),
                retryPolicy = WebDavRetryPolicy(transientDelaysMs = longArrayOf(0L, 0L), jitterUnitRandom = { 0.0 }, sleeper = {}),
                uploadPacer = UploadPacer(sleeper = {}),
                logger = {},
                partialConfirmDelaysMs = longArrayOf(),
                sizeCheckDelaysMs = longArrayOf(),
            )
            client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
            val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
            field.isAccessible = true
            @Suppress("UNCHECKED_CAST")
            (field.get(client) as MutableSet<String>).add(dir)

            client.writeNewTextStrict("$dir/delayed412.json", text)
            assertEquals(2, putHits.get())
        }
    }

    @Test
    fun uploadNewFileStrictAccepts2xxPutWhenPostPutPropfindFailsWith503Or502WithoutDeleting() {
        for (verifyErrCode in listOf(503, 502)) {
            val dir = "backup/objects/post_put_verify_$verifyErrCode"
            val payload = ByteArray(512 * 1024) { (it % 251).toByte() }
            val putHits = AtomicInteger(0)
            val deleteHits = AtomicInteger(0)
            val propfindHits = AtomicInteger(0)
            val interceptor = Interceptor { chain ->
                val req = chain.request()
                when (req.method) {
                    "PUT" -> {
                        putHits.incrementAndGet()
                        req.body!!.writeTo(Buffer())
                        Response.Builder()
                            .request(req)
                            .protocol(Protocol.HTTP_1_1)
                            .code(201)
                            .message("Created")
                            .body("".toResponseBody(null))
                            .build()
                    }
                    "PROPFIND" -> {
                        val hit = propfindHits.incrementAndGet()
                        // First 3 PROPFINDs fail with transient 503/502 (exhausting requireRemoteSizeOrNull's metadata retries);
                        // subsequent probes after backoff succeed with expected size.
                        if (hit <= 3) {
                            Response.Builder()
                                .request(req)
                                .protocol(Protocol.HTTP_1_1)
                                .code(verifyErrCode)
                                .message("Transient Verify Error")
                                .body("".toResponseBody(null))
                                .build()
                        } else {
                            val xml = """<?xml version="1.0" encoding="utf-8"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>${req.url.encodedPath}</d:href><d:propstat><d:prop><d:getcontentlength>${payload.size}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                            Response.Builder()
                                .request(req)
                                .protocol(Protocol.HTTP_1_1)
                                .code(207)
                                .message("Multi-Status")
                                .body(xml.toResponseBody(null))
                                .build()
                        }
                    }
                    "DELETE" -> {
                        deleteHits.incrementAndGet()
                        error("Must NOT delete already-2xx-succeeded file when only post-PUT PROPFIND got $verifyErrCode")
                    }
                    else -> error("Unexpected method ${req.method}")
                }
            }
            val entity = CloudEntity("ppv$verifyErrCode", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
            val client = WebDAVClientImpl(
                entity = entity,
                extra = WebDAVExtra(insecure = false),
                retryPolicy = WebDavRetryPolicy(
                    transientDelaysMs = longArrayOf(0L, 0L),
                    rateLimitDelaysMs = longArrayOf(0L, 0L),
                    jitterUnitRandom = { 0.0 },
                    sleeper = {},
                ),
                uploadPacer = UploadPacer(sleeper = {}),
                logger = {},
                partialConfirmDelaysMs = longArrayOf(),
                sizeCheckDelaysMs = longArrayOf(),
                circuitBreaker = WebDavCircuitBreaker(tripThreshold = 10, sleeper = {}),
            )
            client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
            val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
            field.isAccessible = true
            @Suppress("UNCHECKED_CAST")
            (field.get(client) as MutableSet<String>).add(dir)

            val tmp = File(Files.createTempDirectory("ppv-$verifyErrCode").toFile().apply { deleteOnExit() }, "part.aai").apply {
                writeBytes(payload)
                deleteOnExit()
            }
            client.uploadNewFileStrict(
                tmp,
                dir,
                SnapshotRemoteStore.UploadOptions(skipInitialExistsCheck = true, ownedUnreferencedTarget = true),
            )
            assertEquals("Code $verifyErrCode: must not re-upload already-2xx PUT", 1, putHits.get())
            assertEquals("Code $verifyErrCode: must not delete already-2xx PUT", 0, deleteHits.get())
        }
    }

    @Test
    fun putNewBytesAndStreamAccept2xxPutAfterPostPutPropfind503AndRespectThreadInterruption() {
        val dir = "backup/snapshots"
        val text = """{"snapshot":"post-put-503"}"""
        val bytes = text.toByteArray(Charsets.UTF_8)

        // Scenario 1: putNewBytes PUT returns 201, post-PUT PROPFIND returns 503 -> accepted via exact read-back without re-PUT
        run {
            val putHits = AtomicInteger(0)
            val propfindHits = AtomicInteger(0)
            val interceptor = Interceptor { chain ->
                val req = chain.request()
                when (req.method) {
                    "PUT" -> {
                        putHits.incrementAndGet()
                        req.body!!.writeTo(Buffer())
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(201).message("Created").body("".toResponseBody(null)).build()
                    }
                    "PROPFIND" -> {
                        val hit = propfindHits.incrementAndGet()
                        when {
                            hit == 1 -> Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(404).message("Not Found").body("".toResponseBody(null)).build()
                            hit <= 4 -> Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(503).message("Unavailable").body("".toResponseBody(null)).build()
                            else -> {
                                val xml = """<?xml version="1.0" encoding="utf-8"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>${req.url.encodedPath}</d:href><d:propstat><d:prop><d:getcontentlength>${bytes.size}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                                Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(207).message("Multi-Status").body(xml.toResponseBody(null)).build()
                            }
                        }
                    }
                    "GET" -> Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(200).message("OK").body(bytes.toResponseBody(null)).build()
                    else -> error("Unexpected method ${req.method}")
                }
            }
            val entity = CloudEntity("pnb503", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
            val client = WebDAVClientImpl(
                entity = entity,
                extra = WebDAVExtra(insecure = false),
                retryPolicy = WebDavRetryPolicy(
                    rateLimitDelaysMs = longArrayOf(0L, 0L),
                    jitterUnitRandom = { 0.0 },
                    sleeper = {},
                ),
                uploadPacer = UploadPacer(sleeper = {}),
                logger = {},
                partialConfirmDelaysMs = longArrayOf(),
                sizeCheckDelaysMs = longArrayOf(),
            )
            client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
            val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
            field.isAccessible = true
            @Suppress("UNCHECKED_CAST")
            (field.get(client) as MutableSet<String>).add(dir)

            client.writeNewTextStrict("$dir/m503.json", text)
            assertEquals(1, putHits.get())
        }

        // Scenario 2: writeNewBytesStreamStrict PUT returns 201, post-PUT PROPFIND returns 503 -> accepted via exact stream read-back
        run {
            val putHits = AtomicInteger(0)
            val propfindHits = AtomicInteger(0)
            val interceptor = Interceptor { chain ->
                val req = chain.request()
                when (req.method) {
                    "PUT" -> {
                        putHits.incrementAndGet()
                        req.body!!.writeTo(Buffer())
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(201).message("Created").body("".toResponseBody(null)).build()
                    }
                    "PROPFIND" -> {
                        val hit = propfindHits.incrementAndGet()
                        when {
                            hit == 1 -> Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(404).message("Not Found").body("".toResponseBody(null)).build()
                            hit <= 4 -> Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(503).message("Unavailable").body("".toResponseBody(null)).build()
                            else -> {
                                val xml = """<?xml version="1.0" encoding="utf-8"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>${req.url.encodedPath}</d:href><d:propstat><d:prop><d:getcontentlength>${bytes.size}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                                Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(207).message("Multi-Status").body(xml.toResponseBody(null)).build()
                            }
                        }
                    }
                    "GET" -> Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(200).message("OK").body(bytes.toResponseBody(null)).build()
                    else -> error("Unexpected method ${req.method}")
                }
            }
            val entity = CloudEntity("sm503", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
            val client = WebDAVClientImpl(
                entity = entity,
                extra = WebDAVExtra(insecure = false),
                retryPolicy = WebDavRetryPolicy(
                    rateLimitDelaysMs = longArrayOf(0L, 0L),
                    jitterUnitRandom = { 0.0 },
                    sleeper = {},
                ),
                uploadPacer = UploadPacer(sleeper = {}),
                logger = {},
                partialConfirmDelaysMs = longArrayOf(),
                sizeCheckDelaysMs = longArrayOf(),
            )
            client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
            val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
            field.isAccessible = true
            @Suppress("UNCHECKED_CAST")
            (field.get(client) as MutableSet<String>).add(dir)

            client.writeNewBytesStreamStrict("$dir/ms503.bin", "application/octet-stream") { it.write(bytes) }
            assertEquals(1, putHits.get())
        }

        // Scenario 3: Thread interruption during post-PUT sleep must NOT be swallowed by read-back recovery
        run {
            val getHits = AtomicInteger(0)
            val interceptor = Interceptor { chain ->
                val req = chain.request()
                when (req.method) {
                    "PUT" -> {
                        req.body!!.writeTo(Buffer())
                        Thread.currentThread().interrupt()
                        throw java.io.InterruptedIOException("Sleep interrupted")
                    }
                    "PROPFIND" -> Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(404).message("Not Found").body("".toResponseBody(null)).build()
                    "GET" -> {
                        getHits.incrementAndGet()
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(200).message("OK").body(bytes.toResponseBody(null)).build()
                    }
                    else -> error("Unexpected method ${req.method}")
                }
            }
            val entity = CloudEntity("intr", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
            val client = WebDAVClientImpl(
                entity = entity,
                extra = WebDAVExtra(insecure = false),
                retryPolicy = WebDavRetryPolicy(transientDelaysMs = longArrayOf(0L), jitterUnitRandom = { 0.0 }, sleeper = {}),
                uploadPacer = UploadPacer(sleeper = {}),
                logger = {},
                partialConfirmDelaysMs = longArrayOf(),
                sizeCheckDelaysMs = longArrayOf(),
            )
            client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
            val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
            field.isAccessible = true
            @Suppress("UNCHECKED_CAST")
            (field.get(client) as MutableSet<String>).add(dir)

            try {
                assertThrows(java.io.InterruptedIOException::class.java) {
                    client.writeNewBytesStreamStrict("$dir/interrupted.bin", "application/octet-stream") { it.write(bytes) }
                }
                assertTrue("Interrupt flag must remain set", Thread.currentThread().isInterrupted)
                assertEquals("Must not issue read-back GET after thread interruption", 0, getHits.get())
            } finally {
                Thread.interrupted()
            }
        }
    }

    @Test
    fun delayed412PartialCleanupPreservesSameOffsetStallCountAcrossAttempts() {
        val dir = "backup/objects/delayed412_stall"
        val payload = ByteArray(1024 * 1024) { (it % 251).toByte() } // 1 MiB
        val putHits = AtomicInteger(0)
        val deleteHits = AtomicInteger(0)
        val partialMaterialized = AtomicBoolean(false)

        val interceptor = Interceptor { chain ->
            val req = chain.request()
            when (req.method) {
                "PUT" -> {
                    when (val hit = putHits.incrementAndGet()) {
                        1, 3 -> {
                            // Stall deterministically at 512 KiB
                            val partialSink = object : ForwardingSink(Buffer()) {
                                var total = 0L
                                override fun write(source: Buffer, byteCount: Long) {
                                    if (total >= 512L * 1024L) {
                                        throw java.net.SocketException("Connection reset by peer")
                                    }
                                    super.write(source, byteCount)
                                    total += byteCount
                                }
                            }.buffer()
                            req.body!!.writeTo(partialSink)
                            error("Should have stalled at hit $hit")
                        }
                        2 -> {
                            // Partial from attempt 1 materialized during backoff -> delayed HTTP 412
                            partialMaterialized.set(true)
                            Response.Builder()
                                .request(req)
                                .protocol(Protocol.HTTP_1_1)
                                .code(412)
                                .message("Precondition Failed")
                                .body("".toResponseBody(null))
                                .build()
                        }
                        else -> error("Unexpected PUT hit $hit")
                    }
                }
                "PROPFIND" -> {
                    if (!partialMaterialized.get()) {
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(404).message("Not Found").body("".toResponseBody(null)).build()
                    } else {
                        val xml = """<?xml version="1.0" encoding="utf-8"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>${req.url.encodedPath}</d:href><d:propstat><d:prop><d:getcontentlength>${512 * 1024}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"""
                        Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(207).message("Multi-Status").body(xml.toResponseBody(null)).build()
                    }
                }
                "DELETE" -> {
                    deleteHits.incrementAndGet()
                    partialMaterialized.set(false)
                    Response.Builder().request(req).protocol(Protocol.HTTP_1_1).code(204).message("No Content").body("".toResponseBody(null)).build()
                }
                else -> error("Unexpected method ${req.method}")
            }
        }
        val entity = CloudEntity("d412s", CloudType.WEBDAV, "http://127.0.0.1:5244/dav", "u", "p", "backup", "{}", true)
        val client = WebDAVClientImpl(
            entity = entity,
            extra = WebDAVExtra(insecure = false),
            retryPolicy = WebDavRetryPolicy(transientDelaysMs = longArrayOf(0L, 0L, 0L, 0L), jitterUnitRandom = { 0.0 }, sleeper = {}),
            uploadPacer = UploadPacer(sleeper = {}),
            logger = {},
            partialConfirmDelaysMs = longArrayOf(),
            sizeCheckDelaysMs = longArrayOf(),
            circuitBreaker = WebDavCircuitBreaker(tripThreshold = 10, sleeper = {}),
        )
        client.connectForTest(OkHttpClient.Builder().addInterceptor(interceptor).build())
        val field = WebDAVClientImpl::class.java.getDeclaredField("knownExistingDirs")
        field.isAccessible = true
        @Suppress("UNCHECKED_CAST")
        (field.get(client) as MutableSet<String>).add(dir)

        val tmp = File(Files.createTempDirectory("d412s").toFile().apply { deleteOnExit() }, "part.aai").apply {
            writeBytes(payload)
            deleteOnExit()
        }
        val ex = assertThrows(UploadRepeatedStallException::class.java) {
            client.uploadNewFileStrict(
                tmp,
                dir,
                SnapshotRemoteStore.UploadOptions(
                    skipInitialExistsCheck = true,
                    ownedUnreferencedTarget = true,
                    abortOnRepeatedSameOffsetStall = true,
                    minMidStreamStallBytes = 256L * 1024L,
                    repeatedStallAbortThreshold = 2,
                ),
            )
        }
        assertEquals(3, putHits.get())
        assertEquals(1, deleteHits.get())
        assertEquals(2, ex.repeatCount)
        assertEquals(512L * 1024L, ex.stalledAtBytes)
    }

    private fun readLine(input: java.io.InputStream): String {
        val buf = java.io.ByteArrayOutputStream()
        while (true) {
            val b = input.read()
            if (b < 0) break
            if (b == '\n'.code) return buf.toString(Charsets.UTF_8.name()).trimEnd('\r')
            buf.write(b)
        }
        return buf.toString(Charsets.UTF_8.name()).trimEnd('\r')
    }
}
