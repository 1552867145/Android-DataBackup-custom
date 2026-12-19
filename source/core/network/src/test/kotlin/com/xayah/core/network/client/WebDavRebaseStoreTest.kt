package com.xayah.core.network.client

import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.Interceptor
import okhttp3.OkHttpClient
import okhttp3.Protocol
import okhttp3.Request
import okhttp3.Response
import okhttp3.ResponseBody.Companion.toResponseBody
import org.junit.Assert.*
import org.junit.Test
import java.io.IOException

class WebDavRebaseStoreTest {
    private val remote = "codex-phase3-isolated"
    private val root = "$remote/.databackup/packages/com.test/0"
    private val marker = "{\"schemaVersion\":1,\"fixtureId\":\"$remote\",\"metadataWrites\":true}"
    private fun store(requests: MutableList<Request>, endpoint: String = "http://127.0.0.1:57932/dav", debug: Boolean = true,
                      selected: String = remote, reply: (Request) -> Triple<Int, String, String?> = { Triple(200, marker, null) }): WebDavRebaseStore {
        val interceptor = Interceptor { chain ->
            val request = chain.request(); requests += request
            val (code, text, etag) = reply(request)
            Response.Builder().request(request).protocol(Protocol.HTTP_1_1).code(code).message("fixture")
                .body(text.toResponseBody()).apply { etag?.let { header("ETag", it) } }.build()
        }
        return WebDavRebaseStore(selected, endpoint.toHttpUrl(), OkHttpClient.Builder().addInterceptor(interceptor)
            .followRedirects(false).followSslRedirects(false).build(), "codex", "codex-test", debug)
    }
    @Test fun realHostsHostnamesAndOtherDirectoriesCannotWrite() {
        for (host in listOf("https://cloud.example/dav", "http://localhost/dav", "http://192.168.1.2/dav")) {
            val calls = mutableListOf<Request>()
            assertThrows(IllegalArgumentException::class.java) { store(calls, host).writeNewMetadata("$root/representations/r.json", "{}") }
            assertTrue(calls.isEmpty())
        }
        val calls = mutableListOf<Request>()
        assertThrows(IllegalArgumentException::class.java) { store(calls, selected = "real-backup").requireIsolation() }
        assertTrue(calls.isEmpty())
    }
    @Test fun releaseBuildCannotEnableMaintenance() {
        val calls = mutableListOf<Request>()
        assertThrows(IllegalArgumentException::class.java) { store(calls, debug = false).requireIsolation() }
        assertTrue(calls.isEmpty())
    }
    @Test fun badOrMissingMarkerLeavesZeroWrites() {
        for (reply in listOf(Triple(404, "", null), Triple(200, marker.replace("true", "false"), null))) {
            val calls = mutableListOf<Request>()
            assertThrows(Exception::class.java) { store(calls) { reply }.writeNewMetadata("$root/representations/r.json", "{}") }
            assertEquals(listOf("GET"), calls.map { it.method })
        }
    }
    @Test fun archivePathsHaveNoWriteCapability() {
        val calls = mutableListOf<Request>()
        assertThrows(IOException::class.java) { store(calls).writeNewMetadata("$root/objects/o/o.tar", "data") }
        assertEquals(listOf("GET"), calls.map { it.method })
    }
    @Test fun duplicateOrTrailingMarkerIsRejectedBeforeAnyWrite() {
        for (text in listOf(marker.replace("\"schemaVersion\":1", "\"schemaVersion\":0,\"schemaVersion\":1"), marker + "{}")) {
            val calls = mutableListOf<Request>()
            assertThrows(Exception::class.java) { store(calls) { Triple(200, text, null) }.writeNewMetadata("$root/representations/r.json", "{}") }
            assertTrue(calls.none { it.method != "GET" })
        }
    }
    @Test fun headUsesStrongEtagAndConditionalPut() {
        val calls = mutableListOf<Request>()
        val writer = store(calls) { request ->
            when { request.url.encodedPath.endsWith("isolation.json") -> Triple(200, marker, null)
                request.method == "GET" -> Triple(200, "old", "\"etag1\"")
                else -> Triple(204, "", null) }
        }
        writer.replaceHead("$root/.incremental-head.json", "old", "new")
        assertEquals(listOf("GET", "GET", "PUT"), calls.map { it.method })
        assertEquals("\"etag1\"", calls.last().header("If-Match"))
    }
    @Test fun changedHeadAndMissingStrongEtagNeverPut() {
        for ((text, etag) in listOf("other" to "\"e\"", "old" to null, "old" to "W/\"weak\"")) {
            val calls = mutableListOf<Request>()
            val writer = store(calls) { if (it.url.encodedPath.endsWith("isolation.json")) Triple(200, marker, null) else Triple(200, text, etag) }
            assertThrows(Exception::class.java) { writer.replaceHead("$root/.incremental-head.json", "old", "new") }
            assertTrue(calls.none { it.method == "PUT" })
        }
    }
}
