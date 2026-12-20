package com.xayah.core.network.client

import com.xayah.core.util.PackageMaintenanceReadStore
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

/** Packages maintenance preview has no upload, move, mkdir or delete capability. */
internal class WebDavMaintenanceReader(
    remote: String,
    private val host: HttpUrl,
    private val http: OkHttpClient,
    user: String,
    password: String,
) : PackageMaintenanceReadStore {
    private val scope = WebDavMaintenanceScope(remote)
    private val authorization = Credentials.basic(user, password)

    init {
        require(host.query == null && host.fragment == null) { "Maintenance WebDAV host must not contain a query or fragment" }
    }

    private fun url(path: String, directory: Boolean): HttpUrl {
        val builder = host.newBuilder()
        scope.pathSegments(path).forEach { builder.addPathSegment(it) }
        if (directory) builder.addPathSegment("")
        return builder.build()
    }

    private fun request(path: String, directory: Boolean): Request.Builder = Request.Builder()
        .url(url(path, directory))
        .header("Authorization", authorization)
        .header("Accept-Encoding", "identity")

    override fun listDirectory(path: String, refresh: Boolean): List<SnapshotRemoteStore.RemoteEntry>? {
        scope.requireDirectory(path)
        if (!refresh) throw IOException("Maintenance preview requires a refreshed directory listing")
        val request = request(path, true)
            .header("Depth", "1")
            .header("Refresh", "true")
            .method("PROPFIND", PROPFIND_BODY.toRequestBody("application/xml; charset=utf-8".toMediaType()))
            .build()
        http.newCall(request).execute().use { response ->
            if (response.code == 404) return null
            if (response.code != 207) throw failure("PROPFIND", path, response)
            val body = response.body ?: throw IOException("Maintenance PROPFIND has no response body: $path")
            return WebDavMaintenanceXml.parse(body.byteStream(), contentLength(response), request.url)
        }
    }

    override fun openMetadata(path: String): InputStream? {
        scope.requireMetadata(path)
        var currentUrl = url(path, false)
        var hops = 0
        while (true) {
            val reqBuilder = Request.Builder()
                .url(currentUrl)
                .header("Accept-Encoding", "identity")
                .get()
            if (isSameOrigin(currentUrl, host)) {
                reqBuilder.header("Authorization", authorization)
            }
            val response = http.newCall(reqBuilder.build()).execute()
            try {
                if (response.code == 404) {
                    response.close()
                    return null
                }
                if (response.code in REDIRECT_CODES) {
                    val location = response.header("Location")
                        ?: throw failure("GET", path, response)
                    val nextUrl = currentUrl.resolve(location)
                        ?: throw IOException("Maintenance GET redirect has invalid Location for $path: $location")
                    if (nextUrl.scheme != "http" && nextUrl.scheme != "https") {
                        throw IOException("Maintenance GET redirect uses unsupported scheme for $path: ${nextUrl.scheme}")
                    }
                    if (currentUrl.scheme == "https" && nextUrl.scheme != "https") {
                        throw IOException("Maintenance GET redirect downgraded HTTPS to HTTP for $path")
                    }
                    if (hops >= MAX_METADATA_REDIRECTS) {
                        throw IOException("Maintenance GET exceeded max redirects ($MAX_METADATA_REDIRECTS) for $path")
                    }
                    response.close()
                    currentUrl = nextUrl
                    hops++
                    continue
                }
                // Partial content and generic 2xx responses cannot stand in for complete metadata.
                if (response.code != 200) throw failure("GET", path, response)
                val body = response.body ?: throw IOException("Maintenance GET has no response body: $path")
                return MaintenanceLengthCheckedInputStream(body.byteStream(), contentLength(response), response::close)
            } catch (error: Throwable) {
                response.close()
                throw error
            }
        }
    }

    private fun isSameOrigin(a: HttpUrl, b: HttpUrl): Boolean =
        a.scheme == b.scheme && a.host == b.host && a.port == b.port

    private fun failure(method: String, path: String, response: Response) =
        IOException("Maintenance WebDAV $method failed for $path: HTTP ${response.code} ${response.message}")

    private fun contentLength(response: Response): Long {
        val headers = response.headers.values("Content-Length")
        if (headers.size > 1) throw IOException("Maintenance response has duplicate Content-Length")
        val declared = headers.singleOrNull()?.let {
            if (!it.matches(Regex("[0-9]+"))) throw IOException("Maintenance response has invalid Content-Length")
            it.toLongOrNull() ?: throw IOException("Maintenance Content-Length overflows")
        }
        if (declared != null && response.header("Transfer-Encoding") != null) {
            throw IOException("Maintenance response has ambiguous transfer framing")
        }
        val reported = response.body?.contentLength() ?: -1L
        if (declared != null && reported >= 0 && declared != reported) {
            throw IOException("Maintenance response Content-Length disagrees with body")
        }
        return declared ?: reported
    }

    companion object {
        private const val MAX_METADATA_REDIRECTS = 5
        private val REDIRECT_CODES = setOf(301, 302, 303, 307, 308)
        private const val PROPFIND_BODY = "<?xml version=\"1.0\" encoding=\"utf-8\"?>" +
            "<d:propfind xmlns:d=\"DAV:\"><d:prop><d:resourcetype/>" +
            "<d:getcontentlength/></d:prop></d:propfind>"
    }
}

/** Fences paths before constructing a request, including paths supplied by parsed metadata. */
internal class WebDavMaintenanceScope(remote: String) {
    private val root = split(remote)
    private val packageName = Regex("[A-Za-z0-9_]+(?:[.][A-Za-z0-9_]+)*")
    private val userId = Regex("0|[1-9][0-9]*")
    private val version = Regex("user_(?:0|[1-9][0-9]*)(?:@[A-Za-z0-9._-]{1,128})?")
    private val objectId = Regex("(?!\\.{1,2}$)[A-Za-z0-9._-]{1,128}")

    fun pathSegments(path: String): List<String> {
        val segments = split(path)
        if (segments.size < root.size || segments.take(root.size) != root) {
            throw IOException("Maintenance path is outside the selected remote: $path")
        }
        return segments
    }

    private fun relative(path: String) = pathSegments(path).drop(root.size)

    fun requireDirectory(path: String) {
        val parts = relative(path)
        val allowed = parts.isEmpty() || parts == listOf(".databackup") ||
            parts.take(2) == listOf(".databackup", "packages") || parts.firstOrNull() == "apps"
        if (!allowed) throw IOException("Maintenance directory is outside packages scope: $path")
    }

    fun requireMetadata(path: String) {
        if (path.endsWith('/')) throw IOException("Maintenance metadata path names a directory: $path")
        val parts = relative(path)
        val packages = parts.size >= 5 && parts.take(2) == listOf(".databackup", "packages") &&
            packageName.matches(parts[2]) && userId.matches(parts[3]) && parts[3].toIntOrNull() != null
        val packageHead = packages && parts.size == 5 && parts[4] in setOf(".incremental-head.json",
            com.xayah.core.util.SnapshotHeadPublicationGuard.RECOVERY_FILE_NAME)
        val snapshot = packages && parts.size == 6 && parts[4] == "snapshots" &&
            parts[5].endsWith(".json") && objectId.matches(parts[5].removeSuffix(".json"))
        val maintenance = packages && parts.size == 6 && parts[4] == "maintenance" &&
            parts[5].endsWith(".json") && objectId.matches(parts[5].removeSuffix(".json"))
        val representation = packages && parts.size == 6 && parts[4] == "representations" &&
            (parts[5].endsWith(".json") || parts[5].endsWith(".sha256")) &&
            objectId.matches(parts[5].substringBeforeLast('.'))
        val member = packages && parts.size == 6 && parts[4] == "members" &&
            parts[5].matches(Regex("[A-Za-z0-9._-]{1,128}-[a-f0-9]{64}[.]json"))
        val isolation = parts.size == 2 && parts[0] == ".databackup" && parts[1] in setOf("isolation.json", "gc-isolation.json")
        // Legacy app directories can contain a display-label prefix before the package name.
        val appMetadata = parts.size == 4 && parts[0] == "apps" && version.matches(parts[2]) &&
            parts[3] in setOf(".incremental-head.json", "package_restore_config.json",
                com.xayah.core.util.SnapshotHeadPublicationGuard.RECOVERY_FILE_NAME)
        if (!(packageHead || snapshot || maintenance || representation || member || isolation || appMetadata)) {
            throw IOException("Maintenance GET is restricted to packages metadata; object GET is forbidden: $path")
        }
    }

    private fun split(path: String): List<String> {
        val normalized = path.trim('/')
        if (normalized.isEmpty()) return emptyList()
        val parts = normalized.split('/')
        if (parts.any { it.isEmpty() || it == "." || it == ".." || it.any { c -> c == '\\' || c.code < 32 || c.code == 127 } }) {
            throw IOException("Invalid maintenance path: $path")
        }
        return parts
    }
}

/** Verification occurs at EOF; callers must parse through EOF and close the returned stream. */
internal class MaintenanceLengthCheckedInputStream(
    private val delegate: InputStream,
    private val expected: Long,
    private val closeResponse: () -> Unit = {},
) : InputStream() {
    private var count = 0L
    private var closed = false

    override fun read(): Int {
        if (closed) throw IOException("Maintenance stream is closed")
        return delegate.read().also { checked(if (it < 0) -1 else 1) }
    }

    override fun read(b: ByteArray, off: Int, len: Int): Int {
        if (closed) throw IOException("Maintenance stream is closed")
        return delegate.read(b, off, len).also(::checked)
    }

    private fun checked(read: Int) {
        if (read >= 0) {
            count += read
            if (expected >= 0 && count > expected) throw IOException("Maintenance response exceeds Content-Length: $count > $expected")
        } else if (expected >= 0 && count != expected) {
            throw IOException("Maintenance response is truncated: read=$count expected=$expected")
        }
    }

    override fun available(): Int = delegate.available()

    override fun close() {
        if (closed) return
        closed = true
        try {
            delegate.close()
        } finally {
            closeResponse()
        }
    }
}
