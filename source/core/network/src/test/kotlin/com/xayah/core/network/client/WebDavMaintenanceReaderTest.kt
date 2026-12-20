package com.xayah.core.network.client

import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.Interceptor
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Protocol
import okhttp3.Request
import okhttp3.Response
import okhttp3.ResponseBody.Companion.toResponseBody
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.ByteArrayInputStream
import java.io.IOException

class WebDavMaintenanceReaderTest {
    private val remote = "backup"
    private val root = "$remote/.databackup/packages/com.test/0"
    private val manifest = "$root/snapshots/snapshot-1.json"
    private fun reader(requests: MutableList<Request>, headers: List<Pair<String, String>> = emptyList(), reply: (Request) -> Pair<Int, String>): WebDavMaintenanceReader {
        val interceptor = Interceptor { chain ->
            requests += chain.request()
            val (code, text) = reply(chain.request())
            val response = Response.Builder().request(chain.request()).protocol(Protocol.HTTP_1_1).code(code).message("Test")
                .body(text.toResponseBody("application/xml; charset=utf-8".toMediaType()))
            headers.forEach { (name, value) -> response.addHeader(name, value) }
            response.build()
        }
        return WebDavMaintenanceReader(remote, "https://example.test/dav/".toHttpUrl(),
            OkHttpClient.Builder().addInterceptor(interceptor).followRedirects(false).followSslRedirects(false).build(), "test", "test")
    }

    @Test fun approvedMetadataPathsAreReadableButObjectsAreRejectedBeforeHttp() {
        val scope = WebDavMaintenanceScope(remote)
        listOf(manifest, "$root/.incremental-head.json", "$root/maintenance/catalog.json",
            "$remote/apps/com.test/user_0/.incremental-head.json",
            "$remote/apps/Label_com.test/user_0@20261218000000/package_restore_config.json").forEach(scope::requireMetadata)
        val requests = mutableListOf<Request>()
        val reader = reader(requests) { 200 to "{}" }
        listOf("$root/objects/object-1/user.tar.zst", "$root/objects/object-1/user.tar.zst.md5",
            "else/.databackup/packages/com.test/0/snapshots/a.json", "$remote/medium/snapshots/a.json",
            "$root/snapshots/../a.json", "$root/snapshots/a.json/", "$remote/apps/com.test/not-a-version/package_restore_config.json")
            .forEach { path -> assertThrows(IOException::class.java) { reader.openMetadata(path) } }
        assertTrue(requests.isEmpty())
    }

    @Test fun scopeCannotBeEscapedByPrefixTraversalOrUnsafeNames() {
        val scope = WebDavMaintenanceScope(remote)
        listOf("backup-other", "backup/../apps", "backup/.databackup/medium", "backup//apps", "backup/apps/a\\b",
            "backup/apps/\u0000").forEach { assertThrows(IOException::class.java) { scope.requireDirectory(it) } }
        listOf(remote, "$remote/apps", "$remote/.databackup", "$root/objects/object-1").forEach(scope::requireDirectory)
    }

    @Test fun previewOnlyIssuesRefreshedDepthOnePropfindAndMetadataGet() {
        val requests = mutableListOf<Request>()
        val self = "<d:multistatus xmlns:d=\"DAV:\"><d:response><d:href>/dav/backup/</d:href>" +
            "<d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop>" +
            "<d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>"
        val reader = reader(requests) { if (it.method == "PROPFIND") 207 to self else 200 to "{}" }
        assertTrue(reader.listDirectory(remote, true)!!.isEmpty())
        reader.openMetadata(manifest)!!.use { assertEquals("{}", it.bufferedReader().readText()) }
        assertEquals(listOf("PROPFIND", "GET"), requests.map { it.method })
        assertEquals("1", requests.first().header("Depth"))
        assertEquals("true", requests.first().header("Refresh"))
        assertEquals("identity", requests.last().header("Accept-Encoding"))
        assertEquals("/dav/$manifest", requests.last().url.encodedPath)
    }

    @Test fun metadataLargerThanFourMiBIsStreamedAndNotRejectedAsText() {
        val requests = mutableListOf<Request>()
        val data = "{}" + " ".repeat(5 * 1024 * 1024)
        val reader = reader(requests) { 200 to data }
        reader.openMetadata(manifest)!!.use { stream ->
            assertEquals('{'.code, stream.read())
            val buffer = ByteArray(65536)
            var count = 1L
            while (true) { val read = stream.read(buffer); if (read < 0) break; count += read }
            assertEquals(data.length.toLong(), count)
        }
        assertEquals(1, requests.size)
    }

    @Test fun onlyExplicit404MeansMissingAndOnly207IsAListing() {
        val requests = mutableListOf<Request>()
        assertNull(reader(requests) { 404 to "" }.listDirectory(remote, true))
        assertNull(reader(requests) { 404 to "" }.openMetadata(manifest))
        listOf(200, 206, 302, 500).forEach { code ->
            assertThrows(IOException::class.java) { reader(requests) { code to "{}" }.listDirectory(remote, true) }
        }
        listOf(204, 206, 207, 302, 403, 500).forEach { code ->
            assertThrows(IOException::class.java) { reader(requests) { code to "{}" }.openMetadata(manifest) }
        }
    }

    @Test fun ambiguousMalformedAndMismatchedContentLengthsAreRejected() {
        val requests = mutableListOf<Request>()
        val badHeaders = listOf(listOf("Content-Length" to "2", "Content-Length" to "2"),
            listOf("Content-Length" to "abc"), listOf("Content-Length" to "3"),
            listOf("Content-Length" to "2", "Transfer-Encoding" to "chunked"))
        badHeaders.forEach { headers ->
            assertThrows(IOException::class.java) { reader(requests, headers) { 200 to "{}" }.openMetadata(manifest) }
        }
    }

    @Test fun nonRefreshPreviewIsRejectedBeforeSendingARequest() {
        val requests = mutableListOf<Request>()
        assertThrows(IOException::class.java) { reader(requests) { 207 to "" }.listDirectory(remote, false) }
        assertTrue(requests.isEmpty())
    }

    @Test fun metadataStreamChecksLengthAtEofAndClosesResponseOnce() {
        var closed = 0
        val stream = MaintenanceLengthCheckedInputStream(ByteArrayInputStream(byteArrayOf(1, 2)), 3) { closed++ }
        assertEquals(1, stream.read())
        assertEquals(2, stream.read())
        assertThrows(IOException::class.java) { stream.read() }
        stream.close(); stream.close()
        assertEquals(1, closed)
        val oversized = MaintenanceLengthCheckedInputStream(ByteArrayInputStream(byteArrayOf(1, 2)), 1)
        assertEquals(1, oversized.read())
        assertThrows(IOException::class.java) { oversized.read() }
    }

    @Test fun metadataGetFollowsControlled302SignedRedirectWithoutLeakingCredentials() {
        val requests = mutableListOf<Request>()
        val signedUrl = "https://cdn.signed.test/object/snapshot-1.json?sign=abc123"
        val interceptor = Interceptor { chain ->
            requests += chain.request()
            if (chain.request().url.host == "example.test") {
                Response.Builder().request(chain.request()).protocol(Protocol.HTTP_1_1).code(302).message("Found")
                    .header("Location", signedUrl)
                    .body("".toResponseBody("text/plain".toMediaType()))
                    .build()
            } else {
                Response.Builder().request(chain.request()).protocol(Protocol.HTTP_1_1).code(200).message("OK")
                    .body("{\"ok\":true}".toResponseBody("application/json".toMediaType()))
                    .build()
            }
        }
        val reader = WebDavMaintenanceReader(
            remote,
            "https://example.test/dav/".toHttpUrl(),
            OkHttpClient.Builder().addInterceptor(interceptor).followRedirects(false).followSslRedirects(false).build(),
            "test",
            "secret",
        )
        reader.openMetadata(manifest)!!.use { assertEquals("{\"ok\":true}", it.bufferedReader().readText()) }
        assertEquals(2, requests.size)
        assertTrue(requests[0].header("Authorization") != null)
        assertNull(requests[1].header("Authorization"))
        assertEquals("identity", requests[1].header("Accept-Encoding"))
        assertEquals(signedUrl, requests[1].url.toString())
    }

    @Test fun metadataGetRejectsRedirectLoopAndHttpsDowngrade() {
        val loopInterceptor = Interceptor { chain ->
            Response.Builder().request(chain.request()).protocol(Protocol.HTTP_1_1).code(302).message("Found")
                .header("Location", chain.request().url.toString())
                .body("".toResponseBody("text/plain".toMediaType()))
                .build()
        }
        val loopReader = WebDavMaintenanceReader(
            remote,
            "https://example.test/dav/".toHttpUrl(),
            OkHttpClient.Builder().addInterceptor(loopInterceptor).followRedirects(false).followSslRedirects(false).build(),
            "test",
            "secret",
        )
        assertThrows(IOException::class.java) { loopReader.openMetadata(manifest) }

        val downgradeInterceptor = Interceptor { chain ->
            Response.Builder().request(chain.request()).protocol(Protocol.HTTP_1_1).code(302).message("Found")
                .header("Location", "http://cdn.signed.test/plain")
                .body("".toResponseBody("text/plain".toMediaType()))
                .build()
        }
        val downgradeReader = WebDavMaintenanceReader(
            remote,
            "https://example.test/dav/".toHttpUrl(),
            OkHttpClient.Builder().addInterceptor(downgradeInterceptor).followRedirects(false).followSslRedirects(false).build(),
            "test",
            "secret",
        )
        assertThrows(IOException::class.java) { downgradeReader.openMetadata(manifest) }
    }
}
