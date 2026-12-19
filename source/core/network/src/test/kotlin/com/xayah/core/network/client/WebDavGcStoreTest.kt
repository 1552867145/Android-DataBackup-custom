package com.xayah.core.network.client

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
import java.io.IOException

class WebDavGcStoreTest {
    private val remote = "codex-phase4-isolated"
    private val root = "$remote/.databackup/packages/com.test/0"
    private val state = "$root/maintenance/gc-state.json"
    private val plan = "$root/maintenance/gc-test-plan.json"
    private val archive = "$root/objects/old/old.tar.part.00000"
    private val marker = "{\"schemaVersion\":1,\"fixtureId\":\"$remote\",\"metadataWrites\":true,\"permanentDeletes\":true,\"listingsVerified\":true,\"conditionalWritesVerified\":true}"
    private data class Reply(val code: Int, val text: String = "", val etag: String? = null, val length: Long? = null,
                             val extra: Map<String, String> = emptyMap())
    private fun writer(calls: MutableList<Request>, endpoint: String = "http://127.0.0.1:57933/dav", selected: String = remote,
                       debug: Boolean = true, redirects: Boolean = false, reply: (Request) -> Reply = { Reply(200, marker) }): WebDavGcStore {
        val interceptor = Interceptor { chain ->
            val request = chain.request(); calls += request
            val value = reply(request)
            Response.Builder().request(request).protocol(Protocol.HTTP_1_1).code(value.code).message("fixture")
                .body(value.text.toResponseBody()).apply {
                    value.etag?.let { header("ETag", it) }
                    value.length?.let { header("Content-Length", it.toString()) }
                    value.extra.forEach { (key, item) -> header(key, item) }
                }.build()
        }
        return WebDavGcStore(selected, endpoint.toHttpUrl(), OkHttpClient.Builder().addInterceptor(interceptor)
            .followRedirects(redirects).followSslRedirects(redirects).build(), "codex", "codex-test", debug)
    }
    private fun Request.text(): String = Buffer().also { body?.writeTo(it) }.readUtf8()
    private fun Request.isMarker() = url.encodedPath.endsWith("/gc-isolation.json")

    @Test fun realRemoteHostnameReleaseAndRedirectsFailBeforeNetwork() {
        for (endpoint in listOf("https://cloud.example/dav", "http://localhost/dav", "http://192.168.1.2/dav")) {
            val calls = mutableListOf<Request>()
            assertThrows(IllegalArgumentException::class.java) { writer(calls, endpoint).deleteFile(archive, 100) }
            assertTrue(calls.isEmpty())
        }
        for ((selected, debug, redirects) in listOf(Triple("real-backup", true, false), Triple(remote, false, false), Triple(remote, true, true))) {
            val calls = mutableListOf<Request>()
            assertThrows(IllegalArgumentException::class.java) { writer(calls, selected = selected, debug = debug, redirects = redirects).replaceState(state, null, "new") }
            assertTrue(calls.isEmpty())
        }
    }
    @Test fun missingFalseUnknownAndMalformedCapabilitiesNeverWriteOrDelete() {
        val invalid = listOf(marker.replace("\"permanentDeletes\":true", "\"permanentDeletes\":false"),
            marker.replace("\"listingsVerified\":true", "\"listingsVerified\":false"),
            marker.replace("\"conditionalWritesVerified\":true", "\"conditionalWritesVerified\":false"),
            marker.replace("\"schemaVersion\":1", "\"schemaVersion\":0,\"schemaVersion\":1"),
            marker + "{}", marker.dropLast(1), marker.replace("\"metadataWrites\":true", "\"metadataWrites\":\"true\""),
            marker.replace("\"metadataWrites\":true,", ""), marker.replace("\"metadataWrites\":true", "\"unknown\":true"))
        for (text in invalid) {
            val calls = mutableListOf<Request>()
            assertThrows(Exception::class.java) { writer(calls) { Reply(200, text) }.deleteFile(archive, 100) }
            assertEquals(listOf("GET"), calls.map { it.method })
        }
        val calls = mutableListOf<Request>()
        assertThrows(IOException::class.java) { writer(calls) { Reply(404) }.requireIsolation() }
        assertEquals(listOf("GET"), calls.map { it.method })
    }
    @Test fun objectGetAndWritesHaveNoCapability() {
        val calls = mutableListOf<Request>()
        val store = writer(calls)
        assertThrows(IOException::class.java) { store.openMetadata(archive) }
        assertTrue(calls.isEmpty())
        assertThrows(IOException::class.java) { store.writeNewMaintenance(archive, "data") }
        assertTrue(calls.all { it.method == "GET" })
        assertThrows(Exception::class.java) { store.replaceState("$root/.incremental-head.json", null, "data") }
        assertTrue(calls.all { it.method == "GET" })
    }
    @Test fun deleteFenceRejectsDirectoriesMetadataTraversalAndOtherScopes() {
        for (path in listOf("$root/objects/old", "$root/objects/old/other.json", "$root/maintenance/gc-state.json",
            "$root/objects/old/../old.tar", "$root/objects/old/old.tar/extra", "other/.databackup/packages/com.test/0/objects/old/old.tar")) {
            val calls = mutableListOf<Request>()
            assertThrows(Exception::class.java) { writer(calls).deleteFile(path, 100) }
            assertTrue(calls.none { it.method == "HEAD" || it.method == "DELETE" })
        }
    }
    @Test fun immutablePlanIsConditionalAndReadBackVerified() {
        val calls = mutableListOf<Request>(); var saved: String? = null
        val store = writer(calls) { request -> when {
            request.isMarker() -> Reply(200, marker)
            request.method == "MKCOL" -> Reply(405)
            request.method == "PUT" -> { saved = request.text(); Reply(201) }
            else -> Reply(200, requireNotNull(saved))
        } }
        store.writeNewMaintenance(plan, "{\"plan\":1}")
        assertEquals(listOf("GET", "MKCOL", "PUT", "GET"), calls.map { it.method })
        assertEquals("*", calls.single { it.method == "PUT" }.header("If-None-Match"))
    }
    @Test fun immutablePlanLostResponseAndRetryNeverOverwriteExistingPlan() {
        val calls = mutableListOf<Request>(); var saved: String? = null
        val store = writer(calls) { request -> when {
            request.isMarker() -> Reply(200, marker)
            request.method == "MKCOL" -> Reply(405)
            request.method == "PUT" -> if (saved == null) { saved = request.text(); throw IOException("response lost after commit") } else Reply(412)
            else -> Reply(200, requireNotNull(saved))
        } }
        store.writeNewMaintenance(plan, "same")
        store.writeNewMaintenance(plan, "same")
        assertEquals("same", saved)
        assertTrue(calls.filter { it.method == "PUT" }.all { it.header("If-None-Match") == "*" })
        assertThrows(IOException::class.java) { store.writeNewMaintenance(plan, "different") }
        assertEquals("same", saved)
    }
    @Test fun initialStateUsesCreateConditionAndLostResponseIsIdempotent() {
        val calls = mutableListOf<Request>(); var saved: String? = null
        val store = writer(calls) { request -> when {
            request.isMarker() -> Reply(200, marker)
            request.method == "PUT" -> { saved = request.text(); throw IOException("state response lost") }
            saved == null -> Reply(404)
            else -> Reply(200, requireNotNull(saved), "\"state-new\"")
        } }
        store.replaceState(state, null, "new")
        store.replaceState(state, null, "new")
        assertEquals(1, calls.count { it.method == "PUT" })
        assertEquals("*", calls.single { it.method == "PUT" }.header("If-None-Match"))
    }
    @Test fun stateReplacementRequiresExactOldContentAndStrongEtag() {
        for ((old, etag) in listOf("changed" to "\"old\"", "old" to null, "old" to "W/\"weak\"")) {
            val calls = mutableListOf<Request>()
            val store = writer(calls) { if (it.isMarker()) Reply(200, marker) else Reply(200, old, etag) }
            assertThrows(Exception::class.java) { store.replaceState(state, "old", "new") }
            assertTrue(calls.none { it.method == "PUT" })
        }
        val calls = mutableListOf<Request>(); var saved = "old"
        val store = writer(calls) { request -> when {
            request.isMarker() -> Reply(200, marker)
            request.method == "PUT" -> { saved = request.text(); Reply(204) }
            else -> Reply(200, saved, "\"state-old\"")
        } }
        store.replaceState(state, "old", "new")
        assertEquals("\"state-old\"", calls.single { it.method == "PUT" }.header("If-Match"))
    }
    @Test fun statePartialContentAndAmbiguousFramingNeverPut() {
        for (response in listOf(Reply(206, "old", "\"e\""), Reply(200, "old", "\"e\"", 100),
            Reply(200, "old", "\"e\"", 3, mapOf("Transfer-Encoding" to "chunked")))) {
            val calls = mutableListOf<Request>()
            val store = writer(calls) { if (it.isMarker()) Reply(200, marker) else response }
            assertThrows(Exception::class.java) { store.replaceState(state, "old", "new") }
            assertTrue(calls.none { it.method == "PUT" })
        }
    }
    @Test fun deleteRequiresSizeAndStrongEtagAndConfirmedAbsence() {
        val calls = mutableListOf<Request>(); var exists = true
        val store = writer(calls) { request -> when {
            request.isMarker() -> Reply(200, marker)
            request.method == "HEAD" -> if (exists) Reply(200, etag = "\"object\"", length = 100) else Reply(404)
            request.method == "DELETE" -> { exists = false; Reply(204) }
            else -> error("unexpected request")
        } }
        store.deleteFile(archive, 100)
        assertEquals(listOf("GET", "HEAD", "DELETE", "HEAD"), calls.map { it.method })
        assertEquals("\"object\"", calls.single { it.method == "DELETE" }.header("If-Match"))
        store.deleteFile(archive, 100)
        assertEquals(1, calls.count { it.method == "DELETE" })
        assertTrue(calls.none { it.method in setOf("MOVE", "COPY", "PUT") })
    }
    @Test fun changedSizeWeakEtagMissingLengthAndPartialHeadNeverDelete() {
        for (response in listOf(Reply(200, etag = "\"e\"", length = 99), Reply(200, etag = "W/\"e\"", length = 100),
            Reply(200, etag = null, length = 100), Reply(200, etag = "\"e\""), Reply(206, etag = "\"e\"", length = 100))) {
            val calls = mutableListOf<Request>()
            val store = writer(calls) { if (it.isMarker()) Reply(200, marker) else response }
            assertThrows(Exception::class.java) { store.deleteFile(archive, 100) }
            assertTrue(calls.none { it.method == "DELETE" })
        }
    }
    @Test fun deleteLostResponseReconcilesAbsenceWithoutRepeatingDelete() {
        val calls = mutableListOf<Request>(); var exists = true
        val store = writer(calls) { request -> when {
            request.isMarker() -> Reply(200, marker)
            request.method == "HEAD" -> if (exists) Reply(200, etag = "\"e\"", length = 100) else Reply(404)
            request.method == "DELETE" -> { exists = false; throw IOException("delete committed response lost") }
            else -> error("unexpected request")
        } }
        store.deleteFile(archive, 100)
        store.deleteFile(archive, 100)
        assertEquals(1, calls.count { it.method == "DELETE" })
    }
    @Test fun zeroBytePartCanBeDeletedWithExactSizeCondition() {
        val calls = mutableListOf<Request>(); var exists = true
        val store = writer(calls) { request -> when {
            request.isMarker() -> Reply(200, marker)
            request.method == "HEAD" -> if (exists) Reply(200, etag = "\"empty\"", length = 0) else Reply(404)
            else -> { exists = false; Reply(204) }
        } }
        store.deleteFile(archive, 0)
        assertEquals(1, calls.count { it.method == "DELETE" })
        assertEquals("\"empty\"", calls.single { it.method == "DELETE" }.header("If-Match"))
    }
    @Test fun deleteAcknowledgedButNotCompletedOrConditionalFailureRemainPending() {
        for (status in listOf(204, 202, 412, 503, 207)) {
            val calls = mutableListOf<Request>()
            val store = writer(calls) { request -> when {
                request.isMarker() -> Reply(200, marker)
                request.method == "HEAD" -> Reply(200, etag = "\"e\"", length = 100)
                else -> Reply(status)
            } }
            assertThrows(Exception::class.java) { store.deleteFile(archive, 100) }
            assertEquals(1, calls.count { it.method == "DELETE" })
        }
    }
}
