package com.xayah.core.network.client

import android.annotation.SuppressLint
import android.content.Context
import com.xayah.core.common.util.toPathString
import com.xayah.core.model.database.CloudEntity
import com.xayah.core.model.database.WebDAVExtra
import com.xayah.core.network.R
import com.xayah.core.network.io.CountingFileRequestBody
import com.xayah.core.network.io.CountingOutputStreamImpl
import com.xayah.core.network.io.UploadStallException
import com.xayah.core.network.io.UploadStallWatchdog
import com.xayah.core.network.util.getExtraEntity
import com.xayah.core.rootservice.parcelables.PathParcelable
import com.xayah.core.util.GsonUtil
import com.xayah.core.util.FileSnapshotChainUtil
import com.xayah.core.util.LogUtil
import com.xayah.core.util.PathUtil
import com.xayah.core.util.SnapshotRemoteStore
import com.xayah.core.util.PackageMaintenanceReadStore
import com.xayah.core.util.toPathList
import com.xayah.core.util.withMainContext
import com.xayah.libpickyou.PickYouLauncher
import com.xayah.libpickyou.parcelables.DirChildrenParcelable
import com.xayah.libpickyou.parcelables.FileParcelable
import com.xayah.libpickyou.ui.model.PickerType
import com.xayah.libsardine.DavResource
import com.xayah.libsardine.impl.OkHttpSardine
import com.xayah.libsardine.impl.SardineException
import com.xayah.core.util.UploadPacer
import com.xayah.core.util.UploadRepeatedStallException
import okhttp3.Call
import okhttp3.Connection
import okhttp3.ConnectionPool
import okhttp3.EventListener
import okhttp3.Credentials
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import okhttp3.HttpUrl
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response
import okhttp3.internal.http2.ConnectionShutdownException
import okhttp3.internal.http2.StreamResetException
import org.w3c.dom.Element
import org.xml.sax.InputSource
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.IOException
import java.io.InputStream
import java.io.StringReader
import java.io.Writer
import java.util.concurrent.TimeUnit
import java.security.SecureRandom
import java.security.cert.X509Certificate
import javax.net.ssl.SSLContext
import javax.net.ssl.TrustManager
import javax.net.ssl.X509TrustManager
import javax.xml.parsers.DocumentBuilderFactory

class WebDAVClientImpl internal constructor(
    private val entity: CloudEntity,
    private val extra: WebDAVExtra,
    private val retryPolicy: WebDavRetryPolicy,
    private val uploadPacer: UploadPacer,
    private val logger: (String) -> Unit,
    private val partialConfirmDelaysMs: LongArray,
    private val sizeCheckDelaysMs: LongArray,
    private val circuitBreaker: WebDavCircuitBreaker = WebDavCircuitBreaker(),
    private val stallWatchdogFactory: (() -> Unit) -> UploadStallWatchdog = { onTrip ->
        UploadStallWatchdog(
            activeRateLimitProvider = uploadPacer::currentRateLimitBytesPerSec,
            onTrip = onTrip,
        )
    },
) : CloudClient, SnapshotRemoteStore {
    constructor(entity: CloudEntity, extra: WebDAVExtra) : this(
        entity = entity,
        extra = extra,
        retryPolicy = WebDavRetryPolicy(),
        uploadPacer = UploadPacer(),
        logger = { msg -> LogUtil.log { "WebDAVClientImpl" to msg } },
        partialConfirmDelaysMs = DEFAULT_PARTIAL_CONFIRM_DELAYS_MS,
        sizeCheckDelaysMs = DEFAULT_SIZE_CHECK_DELAYS_MS,
    )

    private class PartialRemoteFileException(
        val remotePath: String,
        val actualSize: Long?,
        val expectedSize: Long,
    ) : IOException("Remote file size mismatch for $remotePath: actual=$actualSize expected=$expectedSize")

    private enum class MkcolOutcome {
        CREATED,
        ALREADY_EXISTS,
        MISSING_PARENT,
    }
    // OkHttp reports actual HTTP entity bytes, including retried transfers. Never count PROPFIND as GET.
    private val getBytes = AtomicLong()
    private val putBytes = AtomicLong()
    private val objectGetBytes = AtomicLong()
    private val objectPutBytes = AtomicLong()
    private val callProtocols = ConcurrentHashMap<Call, AtomicReference<String?>>()
    private val transfers = object : EventListener() {
        override fun connectionAcquired(call: Call, connection: Connection) {
            callProtocols[call]?.set(connection.protocol().toString())
        }

        override fun responseBodyEnd(call: Call, byteCount: Long) {
            val request = call.request()
            if (request.method == "GET") {
                getBytes.addAndGet(byteCount)
                if ("objects" in request.url.pathSegments) objectGetBytes.addAndGet(byteCount)
            }
        }

        override fun requestBodyEnd(call: Call, byteCount: Long) {
            val request = call.request()
            if (request.method == "PUT") {
                putBytes.addAndGet(byteCount)
                if ("objects" in request.url.pathSegments) objectPutBytes.addAndGet(byteCount)
            }
        }
    }

    override fun measureTransfers(): () -> String {
        val start = System.nanoTime()
        val get = getBytes.get()
        val put = putBytes.get()
        val objectsIn = objectGetBytes.get()
        val objectsOut = objectPutBytes.get()
        return {
            "WebDAV GET=${getBytes.get() - get} PUT=${putBytes.get() - put} " +
                "objectGET=${objectGetBytes.get() - objectsIn} objectPUT=${objectPutBytes.get() - objectsOut} " +
                "elapsedMs=${(System.nanoTime() - start) / 1_000_000L}"
        }
    }

    private var client: OkHttpSardine? = null
    private var okHttpClient: OkHttpClient? = null
    /** 元数据短请求客户端：补充 90s callTimeout，关闭 OkHttp 隐式重试；与流式大文件下载隔离。 */
    private var metadataClient: OkHttpClient? = null
    /** 上传专用客户端：写超时收紧至 120s，读/总超时按文件大小动态缩放，关闭 OkHttp 隐式重试。 */
    private var uploadClient: OkHttpClient? = null
    /** M1 会话级已知存在目录缓存；遇到 404/409 或删除目录时自动失效并按叶目录优先重建。 */
    private val knownExistingDirs = ConcurrentHashMap.newKeySet<String>()

    companion object {
        private const val MAX_TEXT_BYTES = 4L * 1024L * 1024L
        private const val MAX_XML_BYTES = 16L * 1024L * 1024L
        private const val LARGE_PART_TIMING_LOG_THRESHOLD_BYTES = 32L * 1024L * 1024L
        private const val SAME_OFFSET_STALL_MIN_TOLERANCE_BYTES = 8L * 1024L * 1024L
        private val OCTET_STREAM_MEDIA_TYPE = "application/octet-stream".toMediaType()
        private val DEFAULT_SIZE_CHECK_DELAYS_MS = longArrayOf(500L, 1500L, 3000L)
        private val DEFAULT_PARTIAL_CONFIRM_DELAYS_MS = longArrayOf(500L, 1500L, 3000L)
        private const val PROPFIND_BODY = """<?xml version="1.0" encoding="utf-8"?>
            <d:propfind xmlns:d="DAV:">
              <d:prop>
                <d:resourcetype/>
                <d:getcontentlength/>
                <d:displayname/>
              </d:prop>
            </d:propfind>"""
    }

    private fun log(msg: () -> String): String = run {
        val text = msg()
        logger(text)
        text
    }

    private fun encodePathSegment(segment: String): String =
        HttpUrl.Builder()
            .scheme("http")
            .host("localhost")
            .addPathSegment(segment)
            .build()
            .encodedPath
            .removePrefix("/")

    private fun getPath(path: String) = "${entity.host.trimEnd('/')}/${encodePath(path.trimStart('/'))}"

    private fun encodePath(path: String) = path.split("/").joinToString("/") { segment ->
        if (segment.isEmpty()) "" else encodePathSegment(segment)
    }

    internal fun knownExistingDirsSnapshot(): Set<String> = knownExistingDirs.toSet()

    internal fun connectForTest(baseHttpClient: OkHttpClient) {
        knownExistingDirs.clear()
        val metadataPool = ConnectionPool(5, WebDavUploadTimeouts.METADATA_POOL_KEEP_ALIVE_SEC, TimeUnit.SECONDS)
        val uploadPool = ConnectionPool(4, WebDavUploadTimeouts.UPLOAD_POOL_KEEP_ALIVE_SEC, TimeUnit.SECONDS)
        val base = baseHttpClient.newBuilder()
            .eventListener(transfers)
            .retryOnConnectionFailure(false)
        okHttpClient = base
            .connectTimeout(WebDavUploadTimeouts.METADATA_CONNECT_TIMEOUT_SEC, TimeUnit.SECONDS)
            .readTimeout(WebDavUploadTimeouts.METADATA_READ_TIMEOUT_SEC, TimeUnit.SECONDS)
            .writeTimeout(WebDavUploadTimeouts.METADATA_WRITE_TIMEOUT_SEC, TimeUnit.SECONDS)
            .callTimeout(0, TimeUnit.MILLISECONDS)
            .connectionPool(metadataPool)
            .build()
        metadataClient = okHttpClient!!.newBuilder()
            .callTimeout(WebDavUploadTimeouts.METADATA_CALL_TIMEOUT_SEC, TimeUnit.SECONDS)
            .retryOnConnectionFailure(false)
            .build()
        uploadClient = base
            .connectTimeout(WebDavUploadTimeouts.UPLOAD_CONNECT_TIMEOUT_SEC, TimeUnit.SECONDS)
            .writeTimeout(WebDavUploadTimeouts.UPLOAD_WRITE_TIMEOUT_SEC, TimeUnit.SECONDS)
            .readTimeout(WebDavUploadTimeouts.UPLOAD_MAX_READ_TIMEOUT_SEC, TimeUnit.SECONDS)
            .callTimeout(0, TimeUnit.MILLISECONDS)
            .retryOnConnectionFailure(false)
            .connectionPool(uploadPool)
            .build()
    }

    private fun recordExistingDir(normalizedDir: String) {
        var current = normalizedRemotePath(normalizedDir)
        while (current.isNotEmpty()) {
            knownExistingDirs.add(current)
            current = parentRemotePath(current)
        }
    }

    private fun invalidateDirCache(normalizedDir: String) {
        val target = normalizedRemotePath(normalizedDir)
        if (target.isEmpty()) {
            knownExistingDirs.clear()
            return
        }
        val prefix = "$target/"
        knownExistingDirs.removeIf { it == target || it.startsWith(prefix) }
    }

    private fun evictConnectionPools() {
        runCatching { uploadClient?.connectionPool?.evictAll() }
        runCatching { metadataClient?.connectionPool?.evictAll() }
        runCatching { okHttpClient?.connectionPool?.evictAll() }
    }

    override fun configureUploadPacing(baseInterPartDelayMs: Long) {
        uploadPacer.setBaseInterPartDelayMs(baseInterPartDelayMs)
    }

    override fun awaitInterPartPacing(partIndex: Int, onStatus: (String) -> Unit) {
        val waitedMs = uploadPacer.paceBeforeNextPart(partIndex) { waitMs ->
            val snap = uploadPacer.snapshot()
            val msg = "Inter-part pacing: waiting ${waitMs}ms before part #${partIndex + 1} " +
                "(baseDelayMs=${snap.baseInterPartDelayMs}, currentDelayMs=${snap.currentInterPartDelayMs}, " +
                "rateLimitBps=${snap.currentRateLimitBytesPerSec})"
            log { msg }
            onStatus(msg)
        }
        if (waitedMs > 0L) {
            // 卷间停顿（15-60s）后清理上传连接池空闲连接，避免 <32MiB 分卷复用服务端已半关闭的 keep-alive 连接
            runCatching { uploadClient?.connectionPool?.evictAll() }
        }
    }

    private fun withClient(block: (client: OkHttpSardine) -> Unit) = run {
        if (client == null) throw NullPointerException("Client is null.")
        block(client!!)
    }

    // insecure 是用户为自签名证书 WebDAV 主动开启的选项，信任策略仅在 extra.insecure = true 时生效
    @SuppressLint("TrustAllX509TrustManager")
    override fun connect() {
        knownExistingDirs.clear()
        // insecure 开关仅用于信任自签名 HTTPS 证书；明文 http 与原版行为一致，直接放行。
        val builder = OkHttpClient.Builder()
            .eventListener(transfers)
            .connectTimeout(WebDavUploadTimeouts.METADATA_CONNECT_TIMEOUT_SEC, TimeUnit.SECONDS)
            .retryOnConnectionFailure(false)
        if (extra.insecure) {
            try {
                val trustAllCerts = arrayOf<TrustManager>(
                    object : X509TrustManager {
                        override fun checkClientTrusted(chain: Array<X509Certificate>, authType: String) {}
                        override fun checkServerTrusted(chain: Array<X509Certificate>, authType: String) {}
                        override fun getAcceptedIssuers(): Array<X509Certificate> = arrayOf()
                    }
                )

                val sslContext = SSLContext.getInstance("TLS")
                sslContext.init(null, trustAllCerts, SecureRandom())

                builder.sslSocketFactory(sslContext.socketFactory, trustAllCerts[0] as X509TrustManager)
                builder.hostnameVerifier { _, _ -> true }
            } catch (e: Exception) {
                log { "Failed to configure insecure TLS socket factory: ${formatErrorSummary(e)}" }
            }
        }

        val metadataPool = ConnectionPool(5, WebDavUploadTimeouts.METADATA_POOL_KEEP_ALIVE_SEC, TimeUnit.SECONDS)
        val uploadPool = ConnectionPool(4, WebDavUploadTimeouts.UPLOAD_POOL_KEEP_ALIVE_SEC, TimeUnit.SECONDS)

        okHttpClient = builder
            .readTimeout(WebDavUploadTimeouts.METADATA_READ_TIMEOUT_SEC, TimeUnit.SECONDS)
            .writeTimeout(WebDavUploadTimeouts.METADATA_WRITE_TIMEOUT_SEC, TimeUnit.SECONDS)
            .callTimeout(0, TimeUnit.MILLISECONDS)
            .connectionPool(metadataPool)
            .build()
        metadataClient = okHttpClient!!.newBuilder()
            .callTimeout(WebDavUploadTimeouts.METADATA_CALL_TIMEOUT_SEC, TimeUnit.SECONDS)
            .retryOnConnectionFailure(false)
            .build()
        // 上传专用客户端：O1 读写解耦（write=120s，read/call 按卷大小动态缩放），关闭 OkHttp 隐式重试
        uploadClient = builder
            .connectTimeout(WebDavUploadTimeouts.UPLOAD_CONNECT_TIMEOUT_SEC, TimeUnit.SECONDS)
            .readTimeout(WebDavUploadTimeouts.UPLOAD_MAX_READ_TIMEOUT_SEC, TimeUnit.SECONDS)
            .writeTimeout(WebDavUploadTimeouts.UPLOAD_WRITE_TIMEOUT_SEC, TimeUnit.SECONDS)
            .callTimeout(0, TimeUnit.MILLISECONDS)
            .retryOnConnectionFailure(false)
            .connectionPool(uploadPool)
            .build()
        client = OkHttpSardine(okHttpClient!!).apply {
            setCredentials(entity.user, entity.pass)
            list(entity.host)
        }
    }

    override fun disconnect() {
        knownExistingDirs.clear()
        evictConnectionPools()
        client = null
        okHttpClient = null
        metadataClient = null
        uploadClient = null
    }

    override fun mkdir(dst: String) = withClient { client ->
        log { "mkdir: ${getPath(dst)}" }
        client.createDirectory(getPath(dst))
    }

    override fun mkdirRecursively(dst: String) = withClient { client ->
        val dirs = dst.split("/")
        var currentDir = ""
        for (i in dirs) {
            currentDir += "/$i"
            currentDir = currentDir.trimStart('/')
            if (client.exists(getPath(currentDir)).not()) mkdir(currentDir)
        }
    }

    override fun renameTo(src: String, dst: String) = withClient { client ->
        log { "renameTo: from ${getPath(src)} to ${getPath(dst)}" }
        client.move(getPath(src), getPath(dst), false)
    }

    override fun upload(src: String, dst: String, onUploading: (read: Long, total: Long) -> Unit) {
        val name = PathUtil.getFileName(src)
        val remoteRelPath = if (dst.trim('/').isEmpty()) name else "${dst.trimEnd('/')}/$name"
        val dstPath = getPath(remoteRelPath)
        log { "upload: $src to $dstPath" }
        val srcFile = File(src)
        val srcFileSize = srcFile.length()
        val http = requireUploadCallClient(srcFileSize, followRedirects = true)
        val request = Request.Builder()
            .url(dstPath)
            .put(
                CountingFileRequestBody(
                    file = srcFile,
                    contentType = OCTET_STREAM_MEDIA_TYPE,
                    rateLimiter = uploadPacer::acquireRateTokens,
                ) { written, total -> onUploading(written, total) }
            )
            .header("Authorization", Credentials.basic(entity.user, entity.pass))
            .build()
        http.newCall(request).execute().use { response ->
            if (!response.isSuccessful) {
                throw WebDavHttpException.fromResponse("PUT", remoteRelPath, response)
            }
        }
        // 上传后校验远端大小：跨网段/NAT 下数据连接可能在传输中途失效而服务端仍回 2xx，
        // 只判状态码会把残缺包当成功 —— 随后本地临时包被删，源数据只剩云端残包（2026-09-01
        // FTP 侧实测过同类「假成功」，5.8GiB 只到 4.4GiB）。与 FTP 实现保持一致。
        // 只在远端能报出有效大小（>0）时比对：部分 WebDAV 服务端不返回 getcontentlength，
        // 此时 size() 为 0/-1，不能据此误报。
        // 必须传「相对路径」：size() 内部还会再走一次 getPath()，而 dstPath 已经是完整 URL，
        // 直接传会被拼成 "http://host/http://host/..." → 404（2026-09-13 实测，dufs 日志里
        // 可见 `PROPFIND /http://192.168.1.3:5000/...` 404），校验会静默失效。
        val remoteSize = runCatching { size(remoteRelPath) }.getOrDefault(-1L)
        if (remoteSize > 0 && remoteSize != srcFileSize) {
            runCatching { deleteFile(remoteRelPath) }
            throw IOException("Remote file size mismatch after upload: $remoteSize/$srcFileSize bytes. Transfer may have been truncated by the network, please check connectivity and retry.")
        }
    }

    override fun download(src: String, dst: String, onDownloading: (written: Long, total: Long) -> Unit) = withClient { client ->
        val name = PathUtil.getFileName(src)
        val dstPath = "${dst}/$name"
        log { "download: ${getPath(src)} to $dstPath" }
        val dstOutputStream = File(dstPath).outputStream()
        val srcInputStream = client.get(getPath(src))
        // 接进度回调：远端总大小未知，total 传 -1
        val countingStream = CountingOutputStreamImpl(dstOutputStream, -1) { written, total -> onDownloading(written, total) }
        srcInputStream.copyTo(countingStream)
        countingStream.close()
        srcInputStream.close()
        dstOutputStream.close()
    }

    override fun deleteFile(src: String) = withClient { client ->
        log { "deleteFile: ${getPath(src)}" }
        client.delete(getPath(src))
    }

    override fun removeDirectory(src: String) = withClient { client ->
        log { "removeDirectory: ${getPath(src)}" }
        invalidateDirCache(src)
        client.delete(getPath(src))
    }

    private fun clearEmptyDirectoriesRecursivelyInternal(src: String): Boolean {
        var isEmpty = true
        val children = listFiles(src)
        if (children.files.isNotEmpty()) {
            isEmpty = false
        }
        for (dir in children.directories) {
            val childPath = if (src.isEmpty()) dir.name else "$src/${dir.name}"
            if (!clearEmptyDirectoriesRecursivelyInternal(childPath)) {
                isEmpty = false
            }
        }
        if (isEmpty) {
            removeDirectory(src)
        }
        return isEmpty
    }


    override fun clearEmptyDirectoriesRecursively(src: String) {
        clearEmptyDirectoriesRecursivelyInternal(src.trimEnd('/'))
    }

    override fun deleteRecursively(src: String) = removeDirectory(src)

    override fun listFiles(src: String): DirChildrenParcelable {
        val files = mutableListOf<FileParcelable>()
        val directories = mutableListOf<FileParcelable>()
        withClient { client ->
            val resources = client.list(getPath(src))
            for ((index, resource) in resources.withIndex()) {
                if (index == 0) continue
                val creationTime = runCatching { resource.creation.time }.getOrDefault(0)
                val fileParcelable = FileParcelable(resource.name, creationTime)
                if (resource.isDirectory) directories.add(fileParcelable)
                else files.add(fileParcelable)
            }
        }
        files.sortBy { it.name }
        directories.sortBy { it.name }
        return DirChildrenParcelable(files = files, directories = directories)
    }

    private fun walkFileTreeRecursively(src: String): List<PathParcelable> {
        val pathParcelableList = mutableListOf<PathParcelable>()
        val files = listFiles(src)
        for (i in files.files) {
            pathParcelableList.add(PathParcelable("${src}/${i.name}"))
        }
        for (i in files.directories) {
            pathParcelableList.addAll(walkFileTreeRecursively("${src}/${i.name}"))
        }
        return pathParcelableList
    }

    override fun walkFileTree(src: String): List<PathParcelable> {
        val pathParcelableList = mutableListOf<PathParcelable>()
        withClient { client ->
            val srcFile = client.list(getPath(src))[0]
            if (srcFile.isDirectory) {
                pathParcelableList.addAll(walkFileTreeRecursively(src))
            } else {
                pathParcelableList.add(PathParcelable(src))
            }
        }
        return pathParcelableList
    }

    // 404 = 不存在；其余异常（网络故障、认证失败等）必须抛出，
    // 吞掉会把「服务器连不上」误判成「目标不存在」，误导保留历史备份的归档判断。
    override fun exists(src: String): Boolean = try {
        withClient { client -> client.list(getPath(src)) }
        true
    } catch (e: SardineException) {
        if (e.statusCode == 404) false else throw e
    }

    private fun sizeRecursively(src: String): Long {
        var size = 0L
        withClient { client ->
            val files = listFiles(src)
            for (i in files.files) {
                size += client.list(getPath("${src}/${i.name}"))[0].contentLength
            }
            for (i in files.directories) {
                size += sizeRecursively("${src}/${i.name}")
            }
        }
        return size
    }

    override fun size(src: String): Long {
        var size = 0L
        withClient { client ->
            val srcFile = client.list(getPath(src))[0]
            size += if (srcFile.isDirectory) {
                sizeRecursively(src)
            } else {
                srcFile.contentLength
            }
        }
        log { "size: $size, $src" }
        return size
    }

    override suspend fun testConnection() {
        connect()
        disconnect()
    }

    private fun handleOriginalPath(path: String): String = run {
        val pathSplit = path.toPathList().toMutableList()
        // Remove “$Cloud:”
        pathSplit.removeFirstOrNull()
        pathSplit.toPathString()
    }

    override suspend fun setRemote(context: Context, onSet: suspend (remote: String, extra: String) -> Unit) {
        val extra = entity.getExtraEntity<WebDAVExtra>()!!
        connect()
        val prefix = "${context.getString(R.string.cloud)}:"
        val pickYou = PickYouLauncher(
            checkPermission = false,
            traverseBackend = { listFiles(it.replaceFirst(prefix, "")) },
            mkdirsBackend = { parent, child ->
                runCatching { mkdirRecursively(handleOriginalPath("$parent/$child")) }.isSuccess
            },
            title = context.getString(R.string.select_target_directory),
            pickerType = PickerType.DIRECTORY,
            rootPathList = listOf(prefix),
            defaultPathList = listOf(prefix),
        )
        withMainContext {
            val pathString = pickYou.awaitLaunch(context)
            onSet(handleOriginalPath(pathString), GsonUtil().toJson(extra))
        }
        disconnect()
    }

    // ---------------------------------------------------------------------
    // SnapshotRemoteStore：严格语义，只把明确的 404 视为不存在，其余异常全部抛出。
    // 这些方法不使用 libsardine 的吞异常/宽松包装，直接走 OkHttp。
    // ---------------------------------------------------------------------

    private data class DavResponse(
        val href: String,
        val isDirectory: Boolean,
        val size: Long,
        val displayName: String?,
    )

    private class ResponseInputStream(
        private val response: Response,
        private val delegate: InputStream,
    ) : InputStream() {
        override fun read(): Int = delegate.read()
        override fun read(b: ByteArray): Int = delegate.read(b)
        override fun read(b: ByteArray, off: Int, len: Int): Int = delegate.read(b, off, len)
        override fun available(): Int = delegate.available()
        override fun close() {
            try {
                delegate.close()
            } finally {
                response.close()
            }
        }
    }

    private fun requireHttpClient(upload: Boolean = false): OkHttpClient {
        val http = if (upload) uploadClient else okHttpClient
        return http ?: throw IllegalStateException("WebDAV client is not connected")
    }

    private fun requireMetadataClient(followRedirects: Boolean = true): OkHttpClient {
        val http = metadataClient ?: okHttpClient ?: throw IllegalStateException("WebDAV client is not connected")
        return if (followRedirects) {
            http
        } else {
            http.newBuilder()
                .followRedirects(false)
                .followSslRedirects(false)
                .retryOnConnectionFailure(false)
                .build()
        }
    }

    private fun requireStreamReadClient(): OkHttpClient =
        requireHttpClient(upload = false).newBuilder()
            .callTimeout(0, TimeUnit.MILLISECONDS)
            .retryOnConnectionFailure(false)
            .build()

    private fun requireUploadCallClient(fileSizeBytes: Long, followRedirects: Boolean = false): OkHttpClient {
        val base = requireHttpClient(upload = true)
        val spec = WebDavUploadTimeouts.forFileSize(fileSizeBytes)
        return base.newBuilder()
            .connectTimeout(spec.connectTimeoutSec, TimeUnit.SECONDS)
            .writeTimeout(spec.writeTimeoutSec, TimeUnit.SECONDS)
            .readTimeout(spec.readTimeoutSec, TimeUnit.SECONDS)
            .callTimeout(spec.callTimeoutSec, TimeUnit.SECONDS)
            .retryOnConnectionFailure(false)
            .followRedirects(followRedirects)
            .followSslRedirects(followRedirects)
            .build()
    }

    private fun authorizationHeader(): String = Credentials.basic(entity.user, entity.pass)

    /** Read-only packages metadata preview. Redirects cannot escape into an object GET. */
    override fun maintenanceReader(remote: String): PackageMaintenanceReadStore = WebDavMaintenanceReader(
        remote = remote,
        host = entity.host.toHttpUrl(),
        http = requireHttpClient().newBuilder().followRedirects(false).followSslRedirects(false).build(),
        user = entity.user,
        password = entity.pass,
    )

    fun rebaseStore(remote: String, debuggable: Boolean): com.xayah.core.util.PackageRebaseStore = WebDavRebaseStore(
        remote, entity.host.toHttpUrl(), requireHttpClient().newBuilder().followRedirects(false).followSslRedirects(false).build(),
        entity.user, entity.pass, debuggable,
    )

    fun gcStore(remote: String, debuggable: Boolean): com.xayah.core.util.PackageGcStore = WebDavGcStore(
        remote, entity.host.toHttpUrl(), requireHttpClient().newBuilder().followRedirects(false).followSslRedirects(false).build(),
        entity.user, entity.pass, debuggable,
    )

    private fun normalizedRemotePath(path: String): String = path.trim().trim('/')

    private fun parentRemotePath(path: String): String {
        val normalized = normalizedRemotePath(path)
        val index = normalized.lastIndexOf('/')
        return if (index <= 0) "" else normalized.substring(0, index)
    }

    private fun davRequest(
        path: String,
        method: String,
        body: okhttp3.RequestBody? = null,
        headers: Map<String, String> = emptyMap(),
    ): Request {
        val builder = Request.Builder()
            .url(getPath(path))
            .header("Authorization", authorizationHeader())
        headers.forEach { (name, value) -> builder.header(name, value) }
        builder.method(method, body)
        return builder.build()
    }

    private fun httpFailure(operation: String, path: String, response: Response): WebDavHttpException =
        WebDavHttpException.fromResponse(operation, path, response)

    private fun sanitizeLogValue(value: String?, maxLen: Int = 200): String {
        if (value.isNullOrBlank()) return ""
        val singleLine = value.replace('\r', ' ').replace('\n', ' ').trim()
        return if (singleLine.length <= maxLen) singleLine else singleLine.take(maxLen) + "..."
    }

    private fun formatErrorSummary(error: Throwable): String {
        val topName = error.javaClass.simpleName.ifEmpty { error.javaClass.name }
        val topMsg = sanitizeLogValue(error.message, 200)
        val root = generateSequence(error) { it.cause }.take(8).last()
        val httpError = generateSequence(error) { it.cause }.filterIsInstance<WebDavHttpException>().firstOrNull()
        return buildString {
            append("error=").append(topName)
            if (topMsg.isNotEmpty()) append('(').append(topMsg).append(')')
            if (root !== error) {
                val rootName = root.javaClass.simpleName.ifEmpty { root.javaClass.name }
                val rootMsg = sanitizeLogValue(root.message, 160)
                append(" cause=").append(rootName)
                if (rootMsg.isNotEmpty()) append('(').append(rootMsg).append(')')
            }
            httpError?.retryAfterSeconds?.let { sec ->
                append(" retryAfterSec=").append(sec)
            }
        }
    }

    private inline fun <T> executeMetadataWithRetry(
        operation: String,
        path: String,
        resetEscalationOnSuccess: Boolean = true,
        onStatus: (String) -> Unit = {},
        block: () -> T,
    ): T {
        var attempt = 0
        while (true) {
            val startedAtMs = System.currentTimeMillis()
            try {
                val result = block()
                if (resetEscalationOnSuccess) retryPolicy.recordSuccess()
                return result
            } catch (e: IOException) {
                val elapsedMs = (System.currentTimeMillis() - startedAtMs).coerceAtLeast(0L)
                val decision = retryPolicy.evaluateRetry(e, attempt)
                if (!decision.shouldRetry) {
                    log {
                        "$operation failed permanently path=$path attempt=$attempt " +
                            "category=${decision.category} code=${decision.statusCode} elapsedMs=$elapsedMs " +
                            formatErrorSummary(e)
                    }
                    throw e
                }
                when (decision.category) {
                    WebDavRetryPolicy.RetryCategory.RATE_LIMITED ->
                        uploadPacer.onRateLimitSignal(decision.statusCode ?: 429)
                    WebDavRetryPolicy.RetryCategory.TRANSIENT_SERVER_OR_IO ->
                        uploadPacer.onTransientFailureSignal()
                    WebDavRetryPolicy.RetryCategory.NON_RETRYABLE -> Unit
                }
                if (decision.statusCode == null ||
                    decision.delayMs >= WebDavRetryPolicy.LONG_BACKOFF_EVICT_POOL_THRESHOLD_MS
                ) {
                    evictConnectionPools()
                }
                val msg = "$operation retry path=$path attempt=${attempt + 1}/${decision.maxRetries} " +
                    "category=${decision.category} code=${decision.statusCode} escalated=${decision.escalated} " +
                    "backoffMs=${decision.delayMs} elapsedMs=$elapsedMs ${formatErrorSummary(e)}"
                log { msg }
                onStatus(msg)
                retryPolicy.sleep(decision.delayMs)
                attempt++
            }
        }
    }

    private fun readResponseBytes(response: Response, maxBytes: Long): ByteArray {
        val body = response.body ?: return ByteArray(0)
        val contentLength = body.contentLength()
        if (contentLength > maxBytes) {
            throw IOException("WebDAV response too large: $contentLength > $maxBytes bytes")
        }
        val input = body.byteStream()
        val output = ByteArrayOutputStream()
        val buffer = ByteArray(16 * 1024)
        var total = 0L
        input.use {
            while (true) {
                val read = it.read(buffer)
                if (read < 0) break
                if (read == 0) continue
                total += read
                if (total > maxBytes) throw IOException("WebDAV response exceeded $maxBytes bytes")
                output.write(buffer, 0, read)
            }
        }
        return output.toByteArray()
    }

    private fun elementName(element: Element): String =
        (element.localName ?: element.tagName.substringAfter(':')).lowercase()

    private fun Element.childElements(): List<Element> {
        val result = mutableListOf<Element>()
        val children = childNodes
        for (i in 0 until children.length) {
            val child = children.item(i)
            if (child is Element) result += child
        }
        return result
    }

    private fun parseDavResponses(xml: String): List<DavResponse> {
        if (xml.contains("<!DOCTYPE", ignoreCase = true) || xml.contains("<!ENTITY", ignoreCase = true)) {
            throw IOException("Unsafe XML declaration in WebDAV response")
        }
        val factory = DocumentBuilderFactory.newInstance().apply {
            isNamespaceAware = true
            isExpandEntityReferences = false
            runCatching { setFeature("http://apache.org/xml/features/disallow-doctype-decl", true) }
            runCatching { setFeature("http://xml.org/sax/features/external-general-entities", false) }
            runCatching { setFeature("http://xml.org/sax/features/external-parameter-entities", false) }
        }
        val document = try {
            factory.newDocumentBuilder().parse(InputSource(StringReader(xml)))
        } catch (e: Exception) {
            throw IOException("Failed to parse WebDAV PROPFIND response: ${e.message}", e)
        }
        val root = document.documentElement ?: throw IOException("Empty WebDAV PROPFIND response")
        if (elementName(root) != "multistatus") {
            throw IOException("Unexpected WebDAV PROPFIND root element: ${root.tagName}")
        }
        return root.childElements().filter { elementName(it) == "response" }.map { response ->
            val responseChildren = response.childElements()
            val href = responseChildren.firstOrNull { elementName(it) == "href" }?.textContent?.trim().orEmpty()
            if (href.isEmpty()) throw IOException("WebDAV PROPFIND response is missing href")

            var isDirectory = false
            var size = -1L
            var displayName: String? = null
            val props = mutableListOf<Element>()
            val propstats = responseChildren.filter { elementName(it) == "propstat" }
            if (propstats.isEmpty()) {
                responseChildren.filter { elementName(it) == "prop" }.forEach { props += it }
            } else {
                propstats.forEach { propstat ->
                    val status = propstat.childElements()
                        .firstOrNull { elementName(it) == "status" }
                        ?.textContent
                        ?.trim()
                        .orEmpty()
                    val statusOk = status.isEmpty() || Regex("""\s2\d\d(?:\s|$)""").containsMatchIn(status)
                    if (statusOk) {
                        propstat.childElements()
                            .firstOrNull { elementName(it) == "prop" }
                            ?.let { props += it }
                    }
                }
            }
            props.forEach { prop ->
                prop.childElements().forEach { child ->
                    when (elementName(child)) {
                        "resourcetype" -> {
                            if (child.childElements().any { elementName(it) == "collection" }) {
                                isDirectory = true
                            }
                        }
                        "getcontentlength" -> {
                            size = child.textContent.trim().toLongOrNull() ?: -1L
                        }
                        "displayname" -> {
                            displayName = child.textContent.trim().ifEmpty { null }
                        }
                    }
                }
            }
            if (href.endsWith("/")) isDirectory = true
            DavResponse(href = href, isDirectory = isDirectory, size = size, displayName = displayName)
        }
    }

    /** 执行 PROPFIND；明确 404 返回 null，其余非 2xx 或 XML 解析失败全部抛异常（带 B1 退避重试）。 */
    private fun propfind(
        path: String,
        depth: Int,
        resetEscalationOnSuccess: Boolean = true,
    ): List<DavResponse>? =
        executeMetadataWithRetry("PROPFIND", path, resetEscalationOnSuccess = resetEscalationOnSuccess) {
            val request = davRequest(
                path = path,
                method = "PROPFIND",
                body = PROPFIND_BODY.toRequestBody("application/xml; charset=utf-8".toMediaType()),
                headers = mapOf("Depth" to depth.toString()),
            )
            val response = requireMetadataClient().newCall(request).execute()
            if (response.code == 404) {
                response.close()
                return@executeMetadataWithRetry null
            }
            response.use {
                if (!it.isSuccessful) throw httpFailure("PROPFIND", path, it)
                val xml = readResponseBytes(it, MAX_XML_BYTES).toString(Charsets.UTF_8)
                parseDavResponses(xml)
            }
        }

    private fun requireStrictWriteClient(upload: Boolean = false): OkHttpClient =
        if (upload) {
            requireUploadCallClient(0L, followRedirects = false)
        } else {
            requireMetadataClient(followRedirects = false)
        }

    private fun decodePercentOnly(segment: String): String {
        if ('%' !in segment) return segment
        val out = java.io.ByteArrayOutputStream(segment.length)
        var i = 0
        var plainStart = 0
        while (i < segment.length) {
            if (segment[i] == '%' && i + 2 < segment.length) {
                val hi = Character.digit(segment[i + 1], 16)
                val lo = Character.digit(segment[i + 2], 16)
                if (hi >= 0 && lo >= 0) {
                    if (plainStart < i) {
                        out.write(segment.substring(plainStart, i).toByteArray(Charsets.UTF_8))
                    }
                    out.write((hi shl 4) or lo)
                    i += 3
                    plainStart = i
                    continue
                }
            }
            i++
        }
        if (plainStart < segment.length) {
            out.write(segment.substring(plainStart).toByteArray(Charsets.UTF_8))
        }
        return out.toString(Charsets.UTF_8.name())
    }

    private fun decodeHrefSegments(raw: String): List<String> {
        val path = runCatching { java.net.URI(raw).rawPath }.getOrNull() ?: raw
        return path.split('/').filter { it.isNotEmpty() }.map(::decodePercentOnly)
    }

    private fun probeEntry(path: String, resetEscalationOnSuccess: Boolean = true): DavResponse? {
        val responses = propfind(path, 0, resetEscalationOnSuccess = resetEscalationOnSuccess) ?: return null
        val targetUrl = runCatching { getPath(path).toHttpUrl() }.getOrNull()
        val expectedSegments = targetUrl?.pathSegments?.filter { it.isNotEmpty() }
            ?: decodeHrefSegments(getPath(path))
        val matched = responses.firstOrNull { resp ->
            val resolved = targetUrl?.resolve(resp.href)
            val segments = resolved?.pathSegments?.filter { it.isNotEmpty() }
                ?: decodeHrefSegments(resp.href)
            segments == expectedSegments
        } ?: if (responses.size == 1 && expectedSegments.isEmpty()) responses.first() else null
        return matched
            ?: throw IOException("WebDAV PROPFIND returned no matching href for path: $path")
    }

    private fun remoteSizeStrict(path: String, resetEscalationOnSuccess: Boolean = true): Long? {
        val entry = probeEntry(path, resetEscalationOnSuccess = resetEscalationOnSuccess) ?: return null
        if (entry.size >= 0L) return entry.size
        // 少数 WebDAV 后端不返回 DAV:getcontentlength，退回 HEAD 的 Content-Length（带 B1 退避重试）。
        return executeMetadataWithRetry("HEAD", path, resetEscalationOnSuccess = resetEscalationOnSuccess) {
            val request = davRequest(path = path, method = "HEAD")
            requireMetadataClient().newCall(request).execute().use { response ->
                if (response.code == 404) return@executeMetadataWithRetry null
                if (!response.isSuccessful) throw httpFailure("HEAD", path, response)
                // HEAD 200 未返回 Content-Length 时返回 -1L（文件存在但长度未知），绝不与 404(null) 混淆
                response.header("Content-Length")?.trim()?.toLongOrNull() ?: -1L
            }
        }
    }

    private fun requireRemoteSizeOrNull(
        path: String,
        expected: Long,
        resetEscalationOnSuccess: Boolean = true,
    ): Long? {
        var lastActual: Long? = null
        for (attempt in 0..sizeCheckDelaysMs.size) {
            lastActual = remoteSizeStrict(path, resetEscalationOnSuccess = resetEscalationOnSuccess)
            if (lastActual == expected) return lastActual
            if (attempt < sizeCheckDelaysMs.size) {
                retryPolicy.sleep(sizeCheckDelaysMs[attempt])
            }
        }
        return lastActual
    }

    private fun requireRemoteSize(path: String, expected: Long) {
        val lastActual = requireRemoteSizeOrNull(path, expected)
        if (lastActual == expected) return
        if (lastActual == null) {
            throw IOException("Remote file disappeared after write: $path")
        }
        throw IOException("Remote file size mismatch for $path: actual=$lastActual expected=$expected")
    }

    private fun deleteOwnedPartialAndConfirmAbsent(
        remotePath: String,
        actualSize: Long,
        expectedSize: Long,
        onStatus: (String) -> Unit,
    ) {
        val msg = "P2 cleanup: deleting owned partial path=$remotePath actual=$actualSize expected=$expectedSize"
        log { msg }
        onStatus(msg)
        deleteFileStrictInternal(remotePath, resetEscalationOnSuccess = false)
        for (attempt in 0..partialConfirmDelaysMs.size) {
            val remaining = remoteSizeStrict(remotePath, resetEscalationOnSuccess = false)
            if (remaining == null) {
                log { "P2 cleanup confirmed absent path=$remotePath confirmAttempt=$attempt" }
                return
            }
            if (attempt < partialConfirmDelaysMs.size) {
                retryPolicy.sleep(partialConfirmDelaysMs[attempt])
            }
        }
        throw IOException("Failed to confirm removal of partial remote file: $remotePath")
    }

    private fun readRemoteBytesExact(
        normalized: String,
        maxBytes: Long,
        resetEscalationOnSuccess: Boolean = true,
    ): ByteArray? =
        executeMetadataWithRetry("GET", normalized, resetEscalationOnSuccess = resetEscalationOnSuccess) {
            val request = davRequest(path = normalized, method = "GET")
            val response = requireMetadataClient().newCall(request).execute()
            if (response.code == 404) {
                response.close()
                return@executeMetadataWithRetry null
            }
            response.use {
                if (!it.isSuccessful) throw httpFailure("GET", normalized, it)
                readResponseBytes(it, maxBytes)
            }
        }

    private fun tryAcceptImmutableBytesAfterAmbiguousPut(
        normalized: String,
        expectedBytes: ByteArray,
        reason: String,
        originalError: IOException,
    ): Boolean {
        if (Thread.currentThread().isInterrupted || originalError is java.nio.channels.ClosedByInterruptException) {
            throw originalError
        }
        val remoteSize = try {
            remoteSizeStrict(normalized, resetEscalationOnSuccess = false)
        } catch (probeErr: java.nio.channels.ClosedByInterruptException) {
            Thread.currentThread().interrupt()
            throw probeErr
        } catch (probeErr: IOException) {
            if (Thread.currentThread().isInterrupted) throw probeErr
            originalError.addSuppressed(probeErr)
            return false
        }
        if (remoteSize != expectedBytes.size.toLong()) return false
        val existing = try {
            readRemoteBytesExact(
                normalized,
                maxOf(MAX_TEXT_BYTES, expectedBytes.size.toLong() + 1024L),
                resetEscalationOnSuccess = false,
            )
        } catch (readErr: java.nio.channels.ClosedByInterruptException) {
            Thread.currentThread().interrupt()
            throw readErr
        } catch (readErr: IOException) {
            if (Thread.currentThread().isInterrupted) throw readErr
            originalError.addSuppressed(readErr)
            return false
        }
        if (existing != null && existing.contentEquals(expectedBytes)) {
            log { "PUT text accepted after $reason (exact read-back match): $normalized" }
            retryPolicy.recordSuccess()
            return true
        }
        return false
    }

    private fun remoteMatchesFileExact(normalized: String, localFile: File): Boolean {
        val remoteStream = openInputStreamStrictInternal(normalized, resetEscalationOnSuccess = false) ?: return false
        return remoteStream.use { remote ->
            localFile.inputStream().use { local ->
                val localBuf = ByteArray(64 * 1024)
                val remoteBuf = ByteArray(64 * 1024)
                while (true) {
                    val localRead = local.read(localBuf)
                    if (localRead < 0) {
                        return@use remote.read() < 0
                    }
                    var offset = 0
                    while (offset < localRead) {
                        val n = remote.read(remoteBuf, offset, localRead - offset)
                        if (n < 0) return@use false
                        offset += n
                    }
                    for (i in 0 until localRead) {
                        if (localBuf[i] != remoteBuf[i]) return@use false
                    }
                }
                @Suppress("UNREACHABLE_CODE")
                false
            }
        }
    }

    private fun tryAcceptImmutableStreamAfterAmbiguousPut(
        normalized: String,
        spool: File,
        expectedSize: Long,
        reason: String,
        originalError: IOException,
    ): Boolean {
        if (Thread.currentThread().isInterrupted || originalError is java.nio.channels.ClosedByInterruptException) {
            throw originalError
        }
        val remoteSize = try {
            remoteSizeStrict(normalized, resetEscalationOnSuccess = false)
        } catch (probeErr: java.nio.channels.ClosedByInterruptException) {
            Thread.currentThread().interrupt()
            throw probeErr
        } catch (probeErr: IOException) {
            if (Thread.currentThread().isInterrupted) throw probeErr
            originalError.addSuppressed(probeErr)
            return false
        }
        if (remoteSize != expectedSize) return false
        val matched = try {
            remoteMatchesFileExact(normalized, spool)
        } catch (readErr: java.nio.channels.ClosedByInterruptException) {
            Thread.currentThread().interrupt()
            throw readErr
        } catch (readErr: IOException) {
            if (Thread.currentThread().isInterrupted) throw readErr
            originalError.addSuppressed(readErr)
            return false
        }
        if (matched) {
            log { "PUT stream accepted after $reason (exact read-back match): $normalized" }
            retryPolicy.recordSuccess()
            return true
        }
        return false
    }

    private fun putNewBytes(path: String, bytes: ByteArray, contentType: String) {
        val normalized = normalizedRemotePath(path)
        val parentDir = parentRemotePath(normalized)
        if (existsStrict(normalized)) throw IOException("Remote file already exists: $normalized")
        var attempt = 0
        var repairedMissingParent = false
        var priorAttemptLostResponse = false
        while (true) {
            val startedAtMs = System.currentTimeMillis()
            val request = davRequest(
                path = normalized,
                method = "PUT",
                body = bytes.toRequestBody(contentType.toMediaType()),
                headers = mapOf("If-None-Match" to "*"),
            )
            var putSucceeded = false
            try {
                // PUT 失败（包括 412 或响应丢失）不能证明文件属于本次请求，禁止删除目标。
                requireMetadataClient(followRedirects = false).newCall(request).execute().use { response ->
                    if (!response.isSuccessful) throw httpFailure("PUT", normalized, response)
                }
                putSucceeded = true
                requireRemoteSize(normalized, bytes.size.toLong())
                retryPolicy.recordSuccess()
                return
            } catch (e: IOException) {
                val elapsedMs = (System.currentTimeMillis() - startedAtMs).coerceAtLeast(0L)
                if (!putSucceeded && e is WebDavHttpException && (e.statusCode == 404 || e.statusCode == 409) &&
                    !repairedMissingParent && parentDir.isNotEmpty()
                ) {
                    repairedMissingParent = true
                    invalidateDirCache(parentDir)
                    if (probeEntry(parentDir) == null) {
                        log { "PUT text got HTTP ${e.statusCode} because parent dir was missing; recreating $parentDir" }
                        mkdirsStrict(parentDir)
                        continue
                    }
                }
                if (!putSucceeded && !Thread.currentThread().isInterrupted &&
                    e is WebDavHttpException && e.statusCode == 412 && attempt > 0 && priorAttemptLostResponse
                ) {
                    if (tryAcceptImmutableBytesAfterAmbiguousPut(normalized, bytes, "delayed HTTP 412", e)) {
                        return
                    }
                }
                val decision = retryPolicy.evaluateRetry(e, attempt)
                if (!decision.shouldRetry) {
                    val nonInterrupted = !Thread.currentThread().isInterrupted &&
                        e !is java.nio.channels.ClosedByInterruptException
                    if (nonInterrupted &&
                        decision.category != WebDavRetryPolicy.RetryCategory.NON_RETRYABLE &&
                        (putSucceeded || e !is WebDavHttpException || (attempt > 0 && priorAttemptLostResponse))
                    ) {
                        val reason = if (putSucceeded) {
                            "final-attempt post-PUT verification error"
                        } else {
                            "final-attempt lost response"
                        }
                        if (tryAcceptImmutableBytesAfterAmbiguousPut(normalized, bytes, reason, e)) {
                            return
                        }
                    }
                    log {
                        "PUT text failed permanently path=$normalized attempt=$attempt " +
                            "category=${decision.category} code=${decision.statusCode} elapsedMs=$elapsedMs " +
                            formatErrorSummary(e)
                    }
                    throw e
                }
                if (putSucceeded || e !is WebDavHttpException) {
                    priorAttemptLostResponse = true
                }
                when (decision.category) {
                    WebDavRetryPolicy.RetryCategory.RATE_LIMITED ->
                        uploadPacer.onRateLimitSignal(decision.statusCode ?: 429)
                    WebDavRetryPolicy.RetryCategory.TRANSIENT_SERVER_OR_IO ->
                        uploadPacer.onTransientFailureSignal()
                    WebDavRetryPolicy.RetryCategory.NON_RETRYABLE -> Unit
                }
                if (decision.statusCode == null ||
                    decision.delayMs >= WebDavRetryPolicy.LONG_BACKOFF_EVICT_POOL_THRESHOLD_MS
                ) {
                    evictConnectionPools()
                }
                log {
                    "PUT text retry path=$normalized attempt=${attempt + 1}/${decision.maxRetries} " +
                        "category=${decision.category} code=${decision.statusCode} escalated=${decision.escalated} " +
                        "backoffMs=${decision.delayMs} elapsedMs=$elapsedMs ${formatErrorSummary(e)}"
                }
                retryPolicy.sleep(decision.delayMs)
                val remoteSize = remoteSizeStrict(normalized, resetEscalationOnSuccess = false)
                if (remoteSize != null) {
                    // 不删除目标；若内容与待写字节完全一致（丢回包或 post-PUT 校验瞬态失败场景），可安全接受。
                    if (remoteSize == bytes.size.toLong() &&
                        (putSucceeded || e !is WebDavHttpException || (attempt > 0 && priorAttemptLostResponse))
                    ) {
                        val existing = try {
                            readRemoteBytesExact(
                                normalized,
                                maxOf(MAX_TEXT_BYTES, bytes.size.toLong() + 1024L),
                                resetEscalationOnSuccess = false,
                            )
                        } catch (readErr: java.nio.channels.ClosedByInterruptException) {
                            Thread.currentThread().interrupt()
                            throw readErr
                        } catch (readErr: IOException) {
                            if (Thread.currentThread().isInterrupted) throw readErr
                            e.addSuppressed(readErr)
                            null
                        }
                        if (existing != null && existing.contentEquals(bytes)) {
                            val tag = if (putSucceeded) "post-PUT verification error" else "lost response"
                            log { "PUT text accepted after $tag (exact read-back match): $normalized" }
                            retryPolicy.recordSuccess()
                            return
                        }
                    }
                    throw e
                }
                attempt++
            }
        }
    }

    override fun existsStrict(path: String): Boolean {
        return probeEntry(normalizedRemotePath(path)) != null
    }

    override fun listEntriesStrict(dir: String): List<SnapshotRemoteStore.RemoteEntry>? {
        val normalized = normalizedRemotePath(dir)
        val responses = propfind(normalized, 1) ?: return null
        if (normalized.isNotEmpty()) {
            recordExistingDir(normalized)
        }
        val baseUrl: HttpUrl = getPath(normalized).let { if (it.endsWith("/")) it else "$it/" }.toHttpUrl()
        val targetSegments = baseUrl.pathSegments.filter { it.isNotEmpty() }
        val result = mutableListOf<SnapshotRemoteStore.RemoteEntry>()
        responses.forEach { response ->
            val resolved = baseUrl.resolve(response.href)
                ?: throw IOException("Invalid WebDAV href: ${response.href}")
            val segments = resolved.pathSegments.filter { it.isNotEmpty() }
            if (segments == targetSegments) return@forEach
            if (segments.size != targetSegments.size + 1 || segments.take(targetSegments.size) != targetSegments) {
                throw IOException("Unexpected WebDAV child href for $normalized: ${response.href}")
            }
            val name = segments.last()
            if (name.isEmpty() || name == "." || name == "..") {
                throw IOException("Invalid WebDAV child name in href: ${response.href}")
            }
            val isDirectory = response.isDirectory || response.href.endsWith("/")
            if (isDirectory) {
                val childPath = if (normalized.isEmpty()) name else "$normalized/$name"
                knownExistingDirs.add(childPath)
            }
            result += SnapshotRemoteStore.RemoteEntry(
                name = name,
                size = if (isDirectory) -1L else response.size,
                isDirectory = isDirectory,
            )
        }
        val duplicates = result.groupBy { it.name }.filterValues { it.size > 1 }.keys
        if (duplicates.isNotEmpty()) {
            throw IOException("Duplicate WebDAV children in $normalized: ${duplicates.sorted()}")
        }
        return result.sortedBy { it.name }
    }

    override fun readTextStrict(path: String): String? {
        val normalized = normalizedRemotePath(path)
        if (normalized.substringAfterLast('/') == FileSnapshotChainUtil.HEAD_FILE_NAME) {
            return headPublisher().read(normalized)
        }
        val bytes = readRemoteBytesExact(normalized, MAX_TEXT_BYTES) ?: return null
        return bytes.toString(Charsets.UTF_8)
    }

    override fun openInputStreamStrict(path: String): InputStream? =
        openInputStreamStrictInternal(path, resetEscalationOnSuccess = true)

    private fun openInputStreamStrictInternal(
        path: String,
        resetEscalationOnSuccess: Boolean,
    ): InputStream? {
        val normalized = normalizedRemotePath(path)
        if (normalized.substringAfterLast('/') == FileSnapshotChainUtil.HEAD_FILE_NAME) {
            return headPublisher().read(normalized)?.byteInputStream(Charsets.UTF_8)
        }
        return executeMetadataWithRetry("GET-stream", normalized, resetEscalationOnSuccess = resetEscalationOnSuccess) {
            val request = davRequest(path = normalized, method = "GET")
            val response = requireStreamReadClient().newCall(request).execute()
            if (response.code == 404) {
                response.close()
                return@executeMetadataWithRetry null
            }
            if (!response.isSuccessful) {
                val error = httpFailure("GET", normalized, response)
                response.close()
                throw error
            }
            val body = response.body
            if (body == null) {
                response.close()
                throw IOException("WebDAV GET returned an empty response body for $normalized")
            }
            ResponseInputStream(response, body.byteStream())
        }
    }

    override fun writeNewTextStrict(path: String, text: String) {
        val normalized = normalizedRemotePath(path)
        mkdirsStrict(parentRemotePath(normalized))
        putNewBytes(normalized, text.toByteArray(Charsets.UTF_8), "application/json; charset=utf-8")
    }

    override fun writeNewTextStreamStrict(path: String, producer: (Writer) -> Unit) {
        writeNewBytesStreamStrict(path, "application/json; charset=utf-8") { out ->
            out.bufferedWriter(Charsets.UTF_8).use(producer)
        }
    }

    override fun writeNewBytesStreamStrict(
        path: String,
        contentType: String,
        producer: (java.io.OutputStream) -> Unit,
    ) {
        // Android configures java.io.tmpdir to the app's private cache directory.
        // Finish local serialization first: a producer failure publishes no remote bytes.
        val spool = File.createTempFile("snapshot-manifest-", ".tmp")
        try {
            spool.outputStream().buffered(64 * 1024).use(producer)
            val normalized = normalizedRemotePath(path)
            val parentDir = parentRemotePath(normalized)
            val expectedSize = spool.length()
            mkdirsStrict(parentDir)
            if (existsStrict(normalized)) throw IOException("Remote file already exists: $normalized")
            var attempt = 0
            var repairedMissingParent = false
            var priorAttemptCompleted = false
            while (true) {
                val startedAtMs = System.currentTimeMillis()
                val body = CountingFileRequestBody(
                    file = spool,
                    contentType = contentType.toMediaType(),
                    rateLimiter = uploadPacer::acquireRateTokens,
                ) { _, _ -> }
                val request = davRequest(
                    path = normalized,
                    method = "PUT",
                    body = body,
                    headers = mapOf("If-None-Match" to "*"),
                )
                var putSucceeded = false
                try {
                    // An ambiguous PUT result never authorizes deleting the immutable target.
                    requireUploadCallClient(expectedSize, followRedirects = false).newCall(request).execute().use { response ->
                        if (!response.isSuccessful) throw httpFailure("PUT", normalized, response)
                    }
                    putSucceeded = true
                    requireRemoteSize(normalized, expectedSize)
                    retryPolicy.recordSuccess()
                    return
                } catch (e: IOException) {
                    val elapsedMs = (System.currentTimeMillis() - startedAtMs).coerceAtLeast(0L)
                    val currentCompleted = body.isWriteCompleted &&
                        body.bytesWritten == expectedSize &&
                        (putSucceeded || e !is WebDavHttpException)
                    if (!putSucceeded && e is WebDavHttpException && (e.statusCode == 404 || e.statusCode == 409) &&
                        !repairedMissingParent && parentDir.isNotEmpty()
                    ) {
                        repairedMissingParent = true
                        invalidateDirCache(parentDir)
                        if (probeEntry(parentDir) == null) {
                            log { "PUT stream got HTTP ${e.statusCode} because parent dir was missing; recreating $parentDir" }
                            mkdirsStrict(parentDir)
                            continue
                        }
                    }
                    if (!putSucceeded && !Thread.currentThread().isInterrupted &&
                        e is WebDavHttpException && e.statusCode == 412 && attempt > 0 && priorAttemptCompleted
                    ) {
                        if (tryAcceptImmutableStreamAfterAmbiguousPut(normalized, spool, expectedSize, "delayed HTTP 412", e)) {
                            return
                        }
                    }
                    val decision = retryPolicy.evaluateRetry(e, attempt)
                    if (!decision.shouldRetry) {
                        val nonInterrupted = !Thread.currentThread().isInterrupted &&
                            e !is java.nio.channels.ClosedByInterruptException
                        if (nonInterrupted &&
                            decision.category != WebDavRetryPolicy.RetryCategory.NON_RETRYABLE &&
                            (currentCompleted || (attempt > 0 && priorAttemptCompleted && body.bytesWritten == 0L))
                        ) {
                            val reason = if (putSucceeded) {
                                "final-attempt post-PUT verification error"
                            } else {
                                "final-attempt lost response"
                            }
                            if (tryAcceptImmutableStreamAfterAmbiguousPut(
                                    normalized,
                                    spool,
                                    expectedSize,
                                    reason,
                                    e,
                                )
                            ) {
                                return
                            }
                        }
                        log {
                            "PUT stream failed permanently path=$normalized attempt=$attempt " +
                                "category=${decision.category} code=${decision.statusCode} written=${body.bytesWritten}/$expectedSize " +
                                "elapsedMs=$elapsedMs ${formatErrorSummary(e)}"
                        }
                        throw e
                    }
                    val eligibleForReadBack = currentCompleted ||
                        (attempt > 0 && priorAttemptCompleted && body.bytesWritten == 0L)
                    if (currentCompleted) {
                        priorAttemptCompleted = true
                    } else if (body.bytesWritten > 0L) {
                        priorAttemptCompleted = false
                    }
                    when (decision.category) {
                        WebDavRetryPolicy.RetryCategory.RATE_LIMITED ->
                            uploadPacer.onRateLimitSignal(decision.statusCode ?: 429)
                        WebDavRetryPolicy.RetryCategory.TRANSIENT_SERVER_OR_IO ->
                            uploadPacer.onTransientFailureSignal()
                        WebDavRetryPolicy.RetryCategory.NON_RETRYABLE -> Unit
                    }
                    if (decision.statusCode == null ||
                        decision.delayMs >= WebDavRetryPolicy.LONG_BACKOFF_EVICT_POOL_THRESHOLD_MS
                    ) {
                        evictConnectionPools()
                    }
                    log {
                        "PUT stream retry path=$normalized attempt=${attempt + 1}/${decision.maxRetries} " +
                            "category=${decision.category} code=${decision.statusCode} written=${body.bytesWritten}/$expectedSize " +
                            "escalated=${decision.escalated} backoffMs=${decision.delayMs} elapsedMs=$elapsedMs " +
                            formatErrorSummary(e)
                    }
                    retryPolicy.sleep(decision.delayMs)
                    val remoteSize = remoteSizeStrict(normalized, resetEscalationOnSuccess = false)
                    if (remoteSize != null) {
                        // Never delete immutable manifest/stream files on ambiguous result;
                        // accept only when full write completed and streaming read-back matches byte-for-byte.
                        if (remoteSize == expectedSize && eligibleForReadBack) {
                            val matched = try {
                                remoteMatchesFileExact(normalized, spool)
                            } catch (readErr: java.nio.channels.ClosedByInterruptException) {
                                Thread.currentThread().interrupt()
                                throw readErr
                            } catch (readErr: IOException) {
                                if (Thread.currentThread().isInterrupted) throw readErr
                                e.addSuppressed(readErr)
                                false
                            }
                            if (matched) {
                                log { "PUT stream accepted after lost response (exact read-back match): $normalized" }
                                retryPolicy.recordSuccess()
                                return
                            }
                        }
                        throw e
                    }
                    attempt++
                }
            }
        } finally {
            spool.delete()
        }
    }

    override fun uploadNewFileStrict(
        localFile: File,
        remoteDir: String,
        onUploading: (Long, Long) -> Unit,
    ) {
        uploadNewFileStrict(localFile, remoteDir, SnapshotRemoteStore.UploadOptions(), onUploading)
    }

    /** B2 熔断器 HALF_OPEN 阶段的单次轻量探针：不走内部重试，2xx/404 即视为通道恢复。 */
    private fun probeSingleLightweight(path: String) {
        val normalized = normalizedRemotePath(path)
        val request = davRequest(
            path = normalized,
            method = "PROPFIND",
            body = PROPFIND_BODY.toRequestBody("application/xml; charset=utf-8".toMediaType()),
            headers = mapOf("Depth" to "0"),
        )
        requireMetadataClient().newCall(request).execute().use { response ->
            if (response.code == 404 || response.isSuccessful) return
            throw httpFailure("PROPFIND-probe", normalized, response)
        }
    }

    private fun isLongTimeoutOrStall(error: Throwable): Boolean =
        generateSequence(error) { it.cause }.take(8).any { t ->
            t is UploadStallException ||
                t is java.net.SocketTimeoutException ||
                (t is java.io.InterruptedIOException && t.message?.contains("timeout", ignoreCase = true) == true) ||
                ((t is java.net.SocketException || t is javax.net.ssl.SSLException ||
                    (t is IOException && t !is WebDavHttpException)) &&
                    t.message?.contains("timed out", ignoreCase = true) == true)
        }

    private fun isMidStreamTransportReset(error: Throwable): Boolean =
        generateSequence(error) { it.cause }.take(8).any { t ->
            t is StreamResetException ||
                t is ConnectionShutdownException ||
                t is java.io.EOFException ||
                (t is java.net.SocketException && (
                    t.message?.contains("reset", ignoreCase = true) == true ||
                        t.message?.contains("broken pipe", ignoreCase = true) == true ||
                        t.message?.contains("abort", ignoreCase = true) == true
                    )) ||
                (t is javax.net.ssl.SSLException && (
                    t.message?.contains("reset", ignoreCase = true) == true ||
                        t.message?.contains("broken pipe", ignoreCase = true) == true ||
                        t.message?.contains("abort", ignoreCase = true) == true ||
                        t.message?.contains("closed", ignoreCase = true) == true
                    )) ||
                (t is IOException && t !is WebDavHttpException && (
                    t.message?.contains("unexpected end of stream", ignoreCase = true) == true ||
                        t.message?.contains("connection reset", ignoreCase = true) == true ||
                        t.message?.contains("broken pipe", ignoreCase = true) == true ||
                        t.message?.contains("software caused connection abort", ignoreCase = true) == true ||
                        t.message?.contains("stream was reset", ignoreCase = true) == true
                    ))
        }

    internal fun isSameStallOffsetBand(previousBytes: Long, currentBytes: Long, expectedBytes: Long): Boolean {
        val rawTol = maxOf(SAME_OFFSET_STALL_MIN_TOLERANCE_BYTES, expectedBytes / 100L)
        val tol = minOf(rawTol, maxOf(1024L, expectedBytes / 10L))
        return kotlin.math.abs(currentBytes - previousBytes) <= tol
    }

    override fun uploadNewFileStrict(
        localFile: File,
        remoteDir: String,
        options: SnapshotRemoteStore.UploadOptions,
        onUploading: (Long, Long) -> Unit,
    ) {
        if (!localFile.isFile) throw IOException("Local upload file does not exist: ${localFile.path}")
        val expectedSize = localFile.length()
        val dir = normalizedRemotePath(remoteDir)
        val remotePath = if (dir.isEmpty()) localFile.name else "$dir/${localFile.name}"
        mkdirsStrict(dir)

        // M2: 批量预检确认目标不存在时，首次尝试跳过逐卷 existsStrict，依赖 If-None-Match: *
        if (!options.skipInitialExistsCheck) {
            if (existsStrict(remotePath)) throw IOException("Remote file already exists: $remotePath")
        }

        val ownershipConfirmed = options.ownedUnreferencedTarget
        var attempt = 0
        var repairedMissingParent = false
        var priorAttemptEligibleForLostResponse = false
        var priorAttemptElapsedMs = 0L
        var lastWriteStallBytes = -1L
        var sameOffsetStallCount = 0

        while (true) {
            // B2: 若会话熔断器处于 OPEN，先冷却并发送轻量 PROPFIND 探针，探针通过才恢复大文件 PUT
            circuitBreaker.beforeDataUpload(
                probe = { probeSingleLightweight(dir) },
                onStatus = { msg ->
                    log { msg }
                    options.onStatus(msg)
                },
            )

            val startedAtNs = System.nanoTime()
            val callRef = AtomicReference<Call?>(null)
            val writeFinished = AtomicBoolean(false)
            val writeCompletedNormally = AtomicBoolean(false)
            val stallAbortedWrite = AtomicBoolean(false)
            val watchdog = stallWatchdogFactory {
                if (writeFinished.compareAndSet(false, true)) {
                    val activeCall = callRef.get()
                    if (activeCall != null) {
                        stallAbortedWrite.set(true)
                        activeCall.cancel()
                    }
                }
            }
            lateinit var requestBody: CountingFileRequestBody
            requestBody = CountingFileRequestBody(
                file = localFile,
                contentType = OCTET_STREAM_MEDIA_TYPE,
                rateLimiter = uploadPacer::acquireRateTokens,
                isCancelled = {
                    if (watchdog.isTripped && writeFinished.compareAndSet(false, true)) {
                        stallAbortedWrite.set(true)
                        true
                    } else {
                        stallAbortedWrite.get()
                    }
                },
                onWriteStart = {
                    writeFinished.set(false)
                    writeCompletedNormally.set(false)
                    stallAbortedWrite.set(false)
                    watchdog.start { requestBody.bytesWritten }
                },
                onWriteEnd = {
                    val claimedCompletion = requestBody.isWriteCompleted && writeFinished.compareAndSet(false, true)
                    if (claimedCompletion) {
                        writeCompletedNormally.set(true)
                    } else {
                        writeFinished.set(true)
                    }
                    watchdog.stop()
                },
            ) { written, total -> onUploading(written, total) }
            val request = davRequest(
                path = remotePath,
                method = "PUT",
                body = requestBody,
                headers = mapOf("If-None-Match" to "*"),
            )
            val requestScheme = request.url.scheme
            var negotiatedProtocol: String? = null
            var putSucceeded = false
            try {
                val protocolRef = AtomicReference<String?>(null)
                val call = requireUploadCallClient(expectedSize, followRedirects = false).newCall(request)
                callProtocols[call] = protocolRef
                callRef.set(call)
                try {
                    call.execute().use { response ->
                        negotiatedProtocol = response.protocol.toString()
                        if (!response.isSuccessful) {
                            throw httpFailure("PUT", remotePath, response)
                        }
                    }
                } finally {
                    val recordedProtocol = callProtocols.remove(call)?.get()
                    if (negotiatedProtocol == null && recordedProtocol != null) {
                        negotiatedProtocol = recordedProtocol
                    }
                    writeFinished.set(true)
                    watchdog.stop()
                    callRef.set(null)
                }
                putSucceeded = true
                val responseDoneNs = System.nanoTime()
                val verifiedSize = requireRemoteSizeOrNull(remotePath, expectedSize, resetEscalationOnSuccess = false)
                if (verifiedSize != expectedSize) {
                    throw PartialRemoteFileException(remotePath, verifiedSize, expectedSize)
                }
                val verifyDoneNs = System.nanoTime()
                retryPolicy.recordSuccess()
                circuitBreaker.onSuccess()
                val httpTotalMs = ((responseDoneNs - startedAtNs).coerceAtLeast(0L)) / 1_000_000L
                val verifyMs = ((verifyDoneNs - responseDoneNs).coerceAtLeast(0L)) / 1_000_000L
                val totalMs = (((verifyDoneNs - startedAtNs).coerceAtLeast(0L)) / 1_000_000L).coerceAtLeast(1L)
                if (expectedSize >= LARGE_PART_TIMING_LOG_THRESHOLD_BYTES) {
                    // 单个大分卷上传完成后清理上传池空闲连接，确保下一大分卷获得全新 TCP 流与拥塞窗口，
                    // 避免有状态 NAT/路由器/VPN/反代的单流长连接配额或空闲断链导致 isOneShot 重试浪费。
                    runCatching { uploadClient?.connectionPool?.evictAll() }
                    val writeMs = requestBody.writeTotalMs
                    val awaitResponseMs = (httpTotalMs - writeMs).coerceAtLeast(0L)
                    val protocolField = negotiatedProtocol?.let { " protocol=$it" } ?: ""
                    val okMsg = "PUT ok path=$remotePath size=$expectedSize scheme=$requestScheme$protocolField " +
                        "writeMs=$writeMs awaitResponseMs=$awaitResponseMs verifyMs=$verifyMs totalMs=$totalMs " +
                        "rateLimitBps=${uploadPacer.currentRateLimitBytesPerSec()}"
                    log { okMsg }
                    options.onStatus(okMsg)
                }
                uploadPacer.onPartSuccess(expectedSize, totalMs)
                return
            } catch (rawError: IOException) {
                writeFinished.set(true)
                watchdog.stop()
                val attemptElapsedMs = ((System.nanoTime() - startedAtNs).coerceAtLeast(0L)) / 1_000_000L
                val e: IOException = if (
                    !Thread.currentThread().isInterrupted &&
                    watchdog.isTripped &&
                    stallAbortedWrite.get() &&
                    rawError !is WebDavHttpException &&
                    rawError !is PartialRemoteFileException
                ) {
                    UploadStallException(watchdog.tripReason ?: "Upload stalled during writeTo", rawError)
                } else {
                    rawError
                }
                val written = requestBody.bytesWritten
                val phase = if (writeCompletedNormally.get()) "awaitResponse" else "writeTo"
                val diag = buildString {
                    append(" scheme=").append(requestScheme)
                    negotiatedProtocol?.let { append(" protocol=").append(it) }
                    append(" elapsedMs=").append(attemptElapsedMs)
                    append(" writeActiveMs=").append(requestBody.writeActiveMs)
                    if (!writeCompletedNormally.get() && requestBody.writeTotalMs > 0L) {
                        append(" stalledForMs=").append(requestBody.stalledForMs())
                    }
                    append(" phase=").append(phase)
                    append(" writeStage=").append(requestBody.activeStage)
                    append(" readMs=").append(requestBody.readMs)
                    append(" throttleMs=").append(requestBody.throttleMs)
                    append(" socketWriteMs=").append(requestBody.socketWriteMs)
                    append(" rateLimitBps=").append(uploadPacer.currentRateLimitBytesPerSec())
                    if (stallAbortedWrite.get()) {
                        append(" watchdogTripped=true")
                        watchdog.tripReason?.let { append(" watchdogReason=[").append(sanitizeLogValue(it, 160)).append(']') }
                    }
                    append(' ').append(formatErrorSummary(e))
                }

                // M1 自愈：若目标目录在缓存命中后被外部删除，PUT 返回 404/409 时清缓存重建目录并立即重试一次
                if (!putSucceeded && e is WebDavHttpException && (e.statusCode == 404 || e.statusCode == 409) &&
                    !repairedMissingParent && dir.isNotEmpty()
                ) {
                    repairedMissingParent = true
                    invalidateDirCache(dir)
                    if (probeEntry(dir) == null) {
                        val msg = "PUT got HTTP ${e.statusCode} due to missing directory; recreating dir=$dir"
                        log { msg }
                        options.onStatus(msg)
                        mkdirsStrict(dir)
                        priorAttemptEligibleForLostResponse = false
                        priorAttemptElapsedMs = 0L
                        lastWriteStallBytes = -1L
                        sameOffsetStallCount = 0
                        continue
                    }
                }

                // 异步落盘网关自愈：attempt > 0 且拥有独占归属时命中 HTTP 412，说明前次重试在退避期间延迟落盘或留下己方残卷
                if (!putSucceeded && e is WebDavHttpException && e.statusCode == 412 && attempt > 0 && ownershipConfirmed) {
                    val delayedSize = remoteSizeStrict(remotePath, resetEscalationOnSuccess = false)
                    if (delayedSize == expectedSize && priorAttemptEligibleForLostResponse) {
                        val reconfirmed = remoteSizeStrict(remotePath, resetEscalationOnSuccess = false)
                        if (reconfirmed == expectedSize) {
                            val msg = "PUT accepted after delayed HTTP 412 lost response path=$remotePath " +
                                "remoteSize=$reconfirmed attempt=$attempt$diag"
                            log { msg }
                            options.onStatus(msg)
                            retryPolicy.recordSuccess()
                            circuitBreaker.onSuccess()
                            evictConnectionPools()
                            if (priorAttemptElapsedMs > 0L) {
                                uploadPacer.onPartSuccess(expectedSize, priorAttemptElapsedMs)
                            } else {
                                uploadPacer.onPartSuccess(0L, 0L)
                            }
                            return
                        }
                        if (reconfirmed != null && reconfirmed != expectedSize) {
                            deleteOwnedPartialAndConfirmAbsent(remotePath, reconfirmed, expectedSize, options.onStatus)
                        }
                    } else if (delayedSize != null) {
                        deleteOwnedPartialAndConfirmAbsent(remotePath, delayedSize, expectedSize, options.onStatus)
                    }
                    val decision412 = retryPolicy.evaluateRetry(
                        java.io.EOFException("HTTP 412 from delayed prior attempt materialization"),
                        attempt,
                    )
                    if (!decision412.shouldRetry) {
                        log {
                            "PUT delayed-412 retries exhausted path=$remotePath attempt=$attempt " +
                                "delayedSize=$delayedSize written=$written/$expectedSize$diag"
                        }
                        throw e
                    }
                    priorAttemptEligibleForLostResponse = false
                    priorAttemptElapsedMs = 0L
                    evictConnectionPools()
                    val msg = "PUT delayed-412 self-heal retry path=$remotePath attempt=${attempt + 1}/${decision412.maxRetries} " +
                        "delayedSize=$delayedSize backoffMs=${decision412.delayMs}$diag"
                    log { msg }
                    options.onStatus(msg)
                    retryPolicy.sleep(decision412.delayMs)
                    attempt++
                    continue
                }

                // 2xx 假成功截断（远端大小不符或文件消失）
                if (e is PartialRemoteFileException) {
                    if (!ownershipConfirmed) {
                        throw IOException(
                            "Remote file size mismatch for $remotePath: actual=${e.actualSize} expected=${e.expectedSize}"
                        )
                    }
                    val syntheticIo = IOException("Remote truncated after 2xx: actual=${e.actualSize} expected=${e.expectedSize}")
                    val decision = retryPolicy.evaluateRetry(
                        java.io.EOFException(syntheticIo.message),
                        attempt,
                    )
                    if (e.actualSize != null) {
                        deleteOwnedPartialAndConfirmAbsent(remotePath, e.actualSize, expectedSize, options.onStatus)
                    }
                    if (!decision.shouldRetry) throw e
                    priorAttemptEligibleForLostResponse = false
                    priorAttemptElapsedMs = 0L
                    lastWriteStallBytes = -1L
                    sameOffsetStallCount = 0
                    uploadPacer.onTransientFailureSignal()
                    evictConnectionPools()
                    val msg = "PUT 2xx-truncated retry path=$remotePath attempt=${attempt + 1}/${decision.maxRetries} " +
                        "written=$written/$expectedSize remoteSize=${e.actualSize} backoffMs=${decision.delayMs}$diag"
                    log { msg }
                    options.onStatus(msg)
                    retryPolicy.sleep(decision.delayMs)
                    attempt++
                    continue
                }

                // B1 统一错误分类与退避
                val decision = retryPolicy.evaluateRetry(e, attempt)
                if (decision.category == WebDavRetryPolicy.RetryCategory.NON_RETRYABLE) {
                    log {
                        "PUT non-retryable failure path=$remotePath attempt=$attempt code=${decision.statusCode} " +
                            "written=$written/$expectedSize$diag"
                    }
                    throw e
                }

                var preProbedRemoteSize: Long? = null
                var hasPreProbedRemoteSize = false
                val currentAttemptLostResponse = writeCompletedNormally.get() &&
                    written >= expectedSize &&
                    (putSucceeded || e !is WebDavHttpException)
                val priorAttemptDelayedMaterialization = attempt > 0 &&
                    priorAttemptEligibleForLostResponse &&
                    written == 0L
                val deferPostPutVerifyProbeToBackoff = putSucceeded &&
                    e is WebDavHttpException &&
                    decision.shouldRetry
                if (decision.category == WebDavRetryPolicy.RetryCategory.TRANSIENT_SERVER_OR_IO &&
                    ownershipConfirmed &&
                    (currentAttemptLostResponse || priorAttemptDelayedMaterialization) &&
                    !deferPostPutVerifyProbeToBackoff
                ) {
                    // 客户端已完整写出并 flush 全部字节，仅在等待 HTTP 响应阶段超时/断连（或前次完整上传在重试前延迟落盘且本次未写字节）：
                    // 先探测并复核远端是否已完整落盘，避免对已成功的上传误惩罚 Pacer 或触发 5-15 分钟熔断冷却。
                    val probedSize = remoteSizeStrict(remotePath, resetEscalationOnSuccess = false)
                    if (probedSize == expectedSize) {
                        val reconfirmed = remoteSizeStrict(remotePath, resetEscalationOnSuccess = false)
                        if (reconfirmed == expectedSize) {
                            val acceptedTag = when {
                                putSucceeded -> "post-PUT verification error"
                                currentAttemptLostResponse -> "lost response"
                                else -> "delayed prior-attempt materialization"
                            }
                            val msg = "PUT accepted after $acceptedTag path=$remotePath written=$written " +
                                "remoteSize=$reconfirmed attempt=$attempt$diag"
                            log { msg }
                            options.onStatus(msg)
                            retryPolicy.recordSuccess()
                            circuitBreaker.onSuccess()
                            evictConnectionPools()
                            if (currentAttemptLostResponse) {
                                uploadPacer.onPartSuccess(expectedSize, attemptElapsedMs.coerceAtLeast(1L))
                            } else if (priorAttemptElapsedMs > 0L) {
                                uploadPacer.onPartSuccess(expectedSize, priorAttemptElapsedMs)
                            } else {
                                uploadPacer.onPartSuccess(0L, 0L)
                            }
                            return
                        }
                        preProbedRemoteSize = reconfirmed
                        hasPreProbedRemoteSize = true
                    } else {
                        preProbedRemoteSize = probedSize
                        hasPreProbedRemoteSize = true
                    }
                }

                val longTimeoutOrStall = isLongTimeoutOrStall(e)
                val midStreamReset = !longTimeoutOrStall && isMidStreamTransportReset(e)
                val isMidStreamWriteStall = (longTimeoutOrStall || midStreamReset) &&
                    !writeCompletedNormally.get() &&
                    written >= options.minMidStreamStallBytes &&
                    written < expectedSize
                if (isMidStreamWriteStall) {
                    if (lastWriteStallBytes >= 0L && isSameStallOffsetBand(lastWriteStallBytes, written, expectedSize)) {
                        sameOffsetStallCount++
                    } else {
                        lastWriteStallBytes = written
                        sameOffsetStallCount = 1
                    }
                } else {
                    lastWriteStallBytes = -1L
                    sameOffsetStallCount = 0
                }

                val shouldAbortRepeatedStall = options.abortOnRepeatedSameOffsetStall &&
                    isMidStreamWriteStall &&
                    sameOffsetStallCount >= options.repeatedStallAbortThreshold.coerceAtLeast(2)

                var circuitTripped = false
                when (decision.category) {
                    WebDavRetryPolicy.RetryCategory.RATE_LIMITED -> {
                        uploadPacer.onRateLimitSignal(decision.statusCode ?: 429)
                        circuitTripped = circuitBreaker.onRateLimitHit(decision.statusCode ?: 429)
                    }
                    WebDavRetryPolicy.RetryCategory.TRANSIENT_SERVER_OR_IO -> {
                        if (longTimeoutOrStall) {
                            // 首次写入期停滞即刻降速，避免下一次重试继续满速撞墙；
                            // 若已命中同位停滞准备立即中止重切，不再二次惩罚 Pacer，避免连续重切把间隔推到 60s / 1.5MiB/s 地板。
                            if (!shouldAbortRepeatedStall) {
                                uploadPacer.onStallSignal()
                                circuitTripped = circuitBreaker.onLongTimeoutOrStallHit()
                            }
                        } else if (!shouldAbortRepeatedStall) {
                            uploadPacer.onTransientFailureSignal()
                        }
                    }
                    WebDavRetryPolicy.RetryCategory.NON_RETRYABLE -> Unit
                }

                if (decision.statusCode == null ||
                    circuitTripped ||
                    shouldAbortRepeatedStall ||
                    decision.delayMs >= WebDavRetryPolicy.LONG_BACKOFF_EVICT_POOL_THRESHOLD_MS
                ) {
                    evictConnectionPools()
                }

                if (shouldAbortRepeatedStall) {
                    // 清理己方残卷（若存在）后立即抛出同位停滞异常，交给上层自适应重切单卷；
                    // 显式透传线程中断，并在探测失败时记录真实 probe_error 而非伪装为 absent。
                    var probeError: Throwable? = null
                    val remoteSize: Long? = try {
                        remoteSizeStrict(remotePath, resetEscalationOnSuccess = false)
                    } catch (err: java.nio.channels.ClosedByInterruptException) {
                        Thread.currentThread().interrupt()
                        throw err
                    } catch (err: IOException) {
                        if (Thread.currentThread().isInterrupted) throw err
                        probeError = err
                        null
                    }
                    val probeLabel = when {
                        probeError != null -> "probe_error(${formatErrorSummary(probeError)})"
                        remoteSize == null -> "absent"
                        remoteSize == expectedSize -> "full($remoteSize)"
                        else -> "partial($remoteSize)"
                    }
                    if (probeError == null && remoteSize != null && remoteSize != expectedSize && ownershipConfirmed) {
                        deleteOwnedPartialAndConfirmAbsent(remotePath, remoteSize, expectedSize, options.onStatus)
                    }
                    val abortMsg = "PUT repeated same-offset stall abort path=$remotePath attempt=${attempt + 1} " +
                        "written=$written/$expectedSize repeatCount=$sameOffsetStallCount " +
                        "probeResult=$probeLabel nextRateLimitBps=${uploadPacer.currentRateLimitBytesPerSec()}$diag"
                    log { abortMsg }
                    options.onStatus(abortMsg)
                    throw UploadRepeatedStallException(
                        remotePath = remotePath,
                        stalledAtBytes = written,
                        expectedBytes = expectedSize,
                        repeatCount = sameOffsetStallCount,
                        message = abortMsg,
                        cause = e,
                    )
                }

                if (decision.category == WebDavRetryPolicy.RetryCategory.RATE_LIMITED) {
                    if (!decision.shouldRetry) {
                        if (ownershipConfirmed) {
                            try {
                                val remoteSize = remoteSizeStrict(remotePath, resetEscalationOnSuccess = false)
                                if (putSucceeded && remoteSize == expectedSize) {
                                    val reconfirmed = remoteSizeStrict(remotePath, resetEscalationOnSuccess = false)
                                    if (reconfirmed == expectedSize) {
                                        val msg = "PUT accepted after post-PUT rate-limited verification error path=$remotePath " +
                                            "written=$written remoteSize=$reconfirmed attempt=$attempt$diag"
                                        log { msg }
                                        options.onStatus(msg)
                                        retryPolicy.recordSuccess()
                                        circuitBreaker.onSuccess()
                                        uploadPacer.onPartSuccess(expectedSize, attemptElapsedMs.coerceAtLeast(1L))
                                        return
                                    }
                                    if (reconfirmed != null && reconfirmed != expectedSize) {
                                        deleteOwnedPartialAndConfirmAbsent(remotePath, reconfirmed, expectedSize, options.onStatus)
                                    }
                                } else if (remoteSize != null && (!putSucceeded || remoteSize != expectedSize)) {
                                    deleteOwnedPartialAndConfirmAbsent(remotePath, remoteSize, expectedSize, options.onStatus)
                                }
                            } catch (cleanupError: java.util.concurrent.CancellationException) {
                                throw cleanupError
                            } catch (cleanupError: Error) {
                                throw cleanupError
                            } catch (cleanupError: java.nio.channels.ClosedByInterruptException) {
                                Thread.currentThread().interrupt()
                                throw cleanupError
                            } catch (cleanupError: IOException) {
                                if (Thread.currentThread().isInterrupted) throw cleanupError
                                log {
                                    "PUT rate-limit exhausted cleanup failed path=$remotePath " +
                                        "attempt=$attempt: ${cleanupError.message}"
                                }
                            } catch (cleanupError: Throwable) {
                                log {
                                    "PUT rate-limit exhausted cleanup failed path=$remotePath " +
                                        "attempt=$attempt: ${cleanupError.message}"
                                }
                            }
                        }
                        log {
                            "PUT rate-limit retries exhausted path=$remotePath attempt=$attempt " +
                                "code=${decision.statusCode} written=$written/$expectedSize$diag"
                        }
                        throw e
                    }
                    if (circuitTripped) {
                        // B2 熔断接管冷却与轻量探针恢复；探针失败达到上限会抛出 WebDavCircuitOpenException 保留断点
                        val tripMsg = "Circuit breaker tripped on HTTP ${decision.statusCode} for $remotePath; entering cooldown$diag"
                        log { tripMsg }
                        options.onStatus(tripMsg)
                        circuitBreaker.beforeDataUpload(
                            probe = { probeSingleLightweight(dir) },
                            onStatus = { msg ->
                                log { msg }
                                options.onStatus(msg)
                            },
                        )
                    } else {
                        val waitMsg = "PUT rate-limited retry path=$remotePath attempt=${attempt + 1}/${decision.maxRetries} " +
                            "code=${decision.statusCode} written=$written/$expectedSize backoffMs=${decision.delayMs}$diag"
                        log { waitMsg }
                        options.onStatus(waitMsg)
                        // 限流先冷却退避，避免立即 PROPFIND/DELETE 再次激怒 WAF
                        retryPolicy.sleep(decision.delayMs)
                    }

                    val remoteSize = remoteSizeStrict(remotePath, resetEscalationOnSuccess = false)
                    when {
                        remoteSize == null -> {
                            if (putSucceeded) {
                                priorAttemptEligibleForLostResponse = true
                                priorAttemptElapsedMs = attemptElapsedMs.coerceAtLeast(1L)
                            } else {
                                priorAttemptEligibleForLostResponse = false
                                priorAttemptElapsedMs = 0L
                            }
                            attempt++
                            continue
                        }
                        remoteSize != expectedSize -> {
                            priorAttemptEligibleForLostResponse = false
                            priorAttemptElapsedMs = 0L
                            if (!ownershipConfirmed) {
                                log {
                                    "PUT partial remote file without ownership proof path=$remotePath " +
                                        "remoteSize=$remoteSize expected=$expectedSize$diag"
                                }
                                throw e
                            }
                            deleteOwnedPartialAndConfirmAbsent(remotePath, remoteSize, expectedSize, options.onStatus)
                            attempt++
                            continue
                        }
                        else -> {
                            if (putSucceeded && ownershipConfirmed && writeCompletedNormally.get() && written >= expectedSize) {
                                val reconfirmed = remoteSizeStrict(remotePath, resetEscalationOnSuccess = false)
                                if (reconfirmed == expectedSize) {
                                    val msg = "PUT accepted after post-PUT rate-limited verification error path=$remotePath " +
                                        "written=$written remoteSize=$reconfirmed attempt=$attempt$diag"
                                    log { msg }
                                    options.onStatus(msg)
                                    retryPolicy.recordSuccess()
                                    circuitBreaker.onSuccess()
                                    uploadPacer.onPartSuccess(expectedSize, attemptElapsedMs.coerceAtLeast(1L))
                                    return
                                }
                                if (reconfirmed != null && reconfirmed != expectedSize) {
                                    deleteOwnedPartialAndConfirmAbsent(remotePath, reconfirmed, expectedSize, options.onStatus)
                                }
                                priorAttemptEligibleForLostResponse = false
                                priorAttemptElapsedMs = 0L
                                attempt++
                                continue
                            }
                            priorAttemptEligibleForLostResponse = false
                            priorAttemptElapsedMs = 0L
                            // 显式 418/429/503 拒绝后远端却出现完整大小文件：绝不盲目接受；
                            // 若拥有本次独占未引用归属证明，保守定向删除并确认不存在后重传，
                            // 避免遗留未引用文件阻塞后续提交（无归属证明则零删除直接中止）。
                            if (!ownershipConfirmed) {
                                throw IOException(
                                    "Unexpected full-sized remote file after HTTP ${decision.statusCode} without ownership proof: $remotePath (size=$remoteSize)",
                                    e,
                                )
                            }
                            deleteOwnedPartialAndConfirmAbsent(remotePath, remoteSize, expectedSize, options.onStatus)
                            attempt++
                            continue
                        }
                    }
                } else {
                    if (circuitTripped && decision.shouldRetry) {
                        val tripMsg = "Circuit breaker tripped on repeated timeout/stall for $remotePath; entering cooldown$diag"
                        log { tripMsg }
                        options.onStatus(tripMsg)
                        circuitBreaker.beforeDataUpload(
                            probe = { probeSingleLightweight(dir) },
                            onStatus = { msg ->
                                log { msg }
                                options.onStatus(msg)
                            },
                        )
                    }
                    var sleptBeforeProbe = false
                    if (deferPostPutVerifyProbeToBackoff && !circuitTripped) {
                        val waitMsg = "PUT post-write verification backoff path=$remotePath " +
                            "attempt=${attempt + 1}/${decision.maxRetries} code=${decision.statusCode} " +
                            "written=$written/$expectedSize backoffMs=${decision.delayMs}$diag"
                        log { waitMsg }
                        options.onStatus(waitMsg)
                        retryPolicy.sleep(decision.delayMs)
                        sleptBeforeProbe = true
                    }
                    // TRANSIENT_SERVER_OR_IO：先探测远端，区分 404 / 残缺卷 / 发完丢回包 / post-PUT 校验瞬态异常
                    val remoteSize = if (hasPreProbedRemoteSize && !circuitTripped && !sleptBeforeProbe) {
                        preProbedRemoteSize
                    } else {
                        remoteSizeStrict(remotePath, resetEscalationOnSuccess = false)
                    }
                    val probeLabel = when {
                        remoteSize == null -> "absent"
                        remoteSize == expectedSize -> "full($remoteSize)"
                        else -> "partial($remoteSize)"
                    }
                    when {
                        remoteSize == null -> {
                            if (!decision.shouldRetry) {
                                log {
                                    "PUT transient retries exhausted path=$remotePath attempt=$attempt " +
                                        "code=${decision.statusCode} written=$written/$expectedSize probeResult=$probeLabel$diag"
                                }
                                throw e
                            }
                            val msg = "PUT transient retry path=$remotePath attempt=${attempt + 1}/${decision.maxRetries} " +
                                "code=${decision.statusCode} written=$written/$expectedSize escalated=${decision.escalated} " +
                                "backoffMs=${if (circuitTripped || sleptBeforeProbe) 0L else decision.delayMs} probeResult=$probeLabel" +
                                " nextRateLimitBps=${uploadPacer.currentRateLimitBytesPerSec()}$diag"
                            log { msg }
                            options.onStatus(msg)
                            val currentEligible = writeCompletedNormally.get() &&
                                written >= expectedSize &&
                                (putSucceeded || e !is WebDavHttpException)
                            if (currentEligible) {
                                priorAttemptEligibleForLostResponse = true
                                priorAttemptElapsedMs = attemptElapsedMs.coerceAtLeast(1L)
                            } else if (written > 0L) {
                                priorAttemptEligibleForLostResponse = false
                                priorAttemptElapsedMs = 0L
                            }
                            if (!circuitTripped && !sleptBeforeProbe) retryPolicy.sleep(decision.delayMs)
                            attempt++
                            continue
                        }

                        remoteSize == expectedSize -> {
                            if (written < expectedSize) {
                                if (attempt > 0 && ownershipConfirmed && priorAttemptEligibleForLostResponse && written == 0L) {
                                    val reconfirmed = remoteSizeStrict(remotePath, resetEscalationOnSuccess = false)
                                    if (reconfirmed == expectedSize) {
                                        val msg = "PUT accepted after delayed prior-attempt materialization path=$remotePath " +
                                            "written=$written remoteSize=$reconfirmed attempt=$attempt$diag"
                                        log { msg }
                                        options.onStatus(msg)
                                        retryPolicy.recordSuccess()
                                        circuitBreaker.onSuccess()
                                        evictConnectionPools()
                                        if (priorAttemptElapsedMs > 0L) {
                                            uploadPacer.onPartSuccess(expectedSize, priorAttemptElapsedMs)
                                        } else {
                                            uploadPacer.onPartSuccess(0L, 0L)
                                        }
                                        return
                                    }
                                    if (reconfirmed != null && reconfirmed != expectedSize) {
                                        deleteOwnedPartialAndConfirmAbsent(remotePath, reconfirmed, expectedSize, options.onStatus)
                                    }
                                    val reconfirmLabel = if (reconfirmed == null) "reconfirm_absent" else "deleted_reconfirm_partial($reconfirmed)"
                                    if (!decision.shouldRetry) {
                                        log {
                                            "PUT retries exhausted after delayed materialization reconfirm mismatch path=$remotePath attempt=$attempt " +
                                                "code=${decision.statusCode} written=$written/$expectedSize probeResult=$reconfirmLabel$diag"
                                        }
                                        throw e
                                    }
                                    val msg = "PUT transient retry after delayed materialization reconfirm mismatch path=$remotePath " +
                                        "attempt=${attempt + 1}/${decision.maxRetries} code=${decision.statusCode} " +
                                        "written=$written/$expectedSize escalated=${decision.escalated} " +
                                        "backoffMs=${if (circuitTripped || sleptBeforeProbe) 0L else decision.delayMs} probeResult=$reconfirmLabel$diag"
                                    log { msg }
                                    options.onStatus(msg)
                                    priorAttemptEligibleForLostResponse = false
                                    priorAttemptElapsedMs = 0L
                                    if (!circuitTripped && !sleptBeforeProbe) retryPolicy.sleep(decision.delayMs)
                                    attempt++
                                    continue
                                }
                                if (attempt == 0 || !ownershipConfirmed) {
                                    throw IOException(
                                        "Remote size ($remoteSize) matches expected ($expectedSize) but client only wrote $written bytes for $remotePath",
                                        e,
                                    )
                                }
                            }
                            if (written >= expectedSize &&
                                (putSucceeded || e !is WebDavHttpException) &&
                                ownershipConfirmed &&
                                writeCompletedNormally.get()
                            ) {
                                // 客户端已完整写出并 flush 全部字节且仅因断连/超时丢回包或 post-PUT 校验瞬态异常，复核一次远端大小一致即可接受
                                val reconfirmed = remoteSizeStrict(remotePath, resetEscalationOnSuccess = false)
                                if (reconfirmed == expectedSize) {
                                    val acceptedTag = if (putSucceeded) "post-PUT verification error" else "lost response"
                                    val msg = "PUT accepted after $acceptedTag path=$remotePath written=$written " +
                                        "remoteSize=$reconfirmed attempt=$attempt$diag"
                                    log { msg }
                                    options.onStatus(msg)
                                    retryPolicy.recordSuccess()
                                    circuitBreaker.onSuccess()
                                    uploadPacer.onPartSuccess(expectedSize, attemptElapsedMs.coerceAtLeast(1L))
                                    return
                                }
                                // 二次复核发现服务端回滚或截断：清理残留（若存在）后继续按正常瞬态重试，不提前放弃
                                if (reconfirmed != null && reconfirmed != expectedSize) {
                                    deleteOwnedPartialAndConfirmAbsent(remotePath, reconfirmed, expectedSize, options.onStatus)
                                }
                                val reconfirmLabel = if (reconfirmed == null) "reconfirm_absent" else "deleted_reconfirm_partial($reconfirmed)"
                                if (!decision.shouldRetry) {
                                    log {
                                        "PUT retries exhausted after lost-response reconfirm mismatch path=$remotePath attempt=$attempt " +
                                            "code=${decision.statusCode} written=$written/$expectedSize probeResult=$reconfirmLabel$diag"
                                    }
                                    throw e
                                }
                                val msg = "PUT transient retry after lost-response reconfirm mismatch path=$remotePath " +
                                    "attempt=${attempt + 1}/${decision.maxRetries} code=${decision.statusCode} " +
                                    "written=$written/$expectedSize escalated=${decision.escalated} " +
                                    "backoffMs=${if (circuitTripped || sleptBeforeProbe) 0L else decision.delayMs} probeResult=$reconfirmLabel$diag"
                                log { msg }
                                options.onStatus(msg)
                                priorAttemptEligibleForLostResponse = false
                                priorAttemptElapsedMs = 0L
                                if (!circuitTripped && !sleptBeforeProbe) retryPolicy.sleep(decision.delayMs)
                                attempt++
                                continue
                            }
                            // 若收到显式 5xx 或 flush/写完成未确认（如 sink.flush 失败/晚到看门狗竞态）而远端落了同尺寸文件且拥有独占归属，
                            // 保守删掉重传避免遗留未校验文件并保留重试预算。
                            if (ownershipConfirmed) {
                                val reasonTag = if (e is WebDavHttpException) "server-error" else "unconfirmed-write"
                                deleteOwnedPartialAndConfirmAbsent(remotePath, remoteSize, expectedSize, options.onStatus)
                                if (!decision.shouldRetry) {
                                    log {
                                        "PUT $reasonTag retries exhausted after full-size cleanup path=$remotePath attempt=$attempt " +
                                            "code=${decision.statusCode} written=$written/$expectedSize probeResult=cleaned_full$diag"
                                    }
                                    throw e
                                }
                                val msg = "PUT $reasonTag full-size cleanup retry path=$remotePath attempt=${attempt + 1}/${decision.maxRetries} " +
                                    "code=${decision.statusCode} written=$written/$expectedSize escalated=${decision.escalated} " +
                                    "backoffMs=${if (circuitTripped || sleptBeforeProbe) 0L else decision.delayMs} probeResult=cleaned_full$diag"
                                log { msg }
                                options.onStatus(msg)
                                priorAttemptEligibleForLostResponse = false
                                priorAttemptElapsedMs = 0L
                                if (!circuitTripped && !sleptBeforeProbe) retryPolicy.sleep(decision.delayMs)
                                attempt++
                                continue
                            }
                            throw e
                        }

                        else -> {
                            // remoteSize != expectedSize（0 字节或截断残缺卷）
                            if (!ownershipConfirmed) {
                                log {
                                    "PUT partial remote file without ownership proof path=$remotePath " +
                                        "written=$written/$expectedSize probeResult=$probeLabel$diag"
                                }
                                throw e
                            }
                            deleteOwnedPartialAndConfirmAbsent(remotePath, remoteSize, expectedSize, options.onStatus)
                            if (!decision.shouldRetry) {
                                log {
                                    "PUT retries exhausted after partial cleanup path=$remotePath attempt=$attempt " +
                                        "code=${decision.statusCode} written=$written/$expectedSize probeResult=$probeLabel$diag"
                                }
                                throw e
                            }
                            priorAttemptEligibleForLostResponse = false
                            priorAttemptElapsedMs = 0L
                            val msg = "PUT partial-cleaned retry path=$remotePath attempt=${attempt + 1}/${decision.maxRetries} " +
                                "code=${decision.statusCode} written=$written/$expectedSize escalated=${decision.escalated} " +
                                "backoffMs=${if (circuitTripped || sleptBeforeProbe) 0L else decision.delayMs} probeResult=deleted_$probeLabel$diag"
                            log { msg }
                            options.onStatus(msg)
                            if (!circuitTripped && !sleptBeforeProbe) retryPolicy.sleep(decision.delayMs)
                            attempt++
                            continue
                        }
                    }
                }
            }
        }
    }

    override fun replaceTextStrict(path: String, text: String) {
        val normalized = normalizedRemotePath(path)
        mkdirsStrict(parentRemotePath(normalized))
        headPublisher().replace(normalized, text)
    }

    override fun replaceTextIfMatchStrict(path: String, expectedText: String?, newText: String) {
        val normalized = normalizedRemotePath(path)
        mkdirsStrict(parentRemotePath(normalized))
        if (normalized.substringAfterLast('/') == FileSnapshotChainUtil.HEAD_FILE_NAME) {
            headPublisher().replaceIfMatch(normalized, expectedText, newText)
            return
        }
        replaceNonHeadTextIfMatchStrict(normalized, expectedText, newText)
    }

    private fun replaceNonHeadTextIfMatchStrict(normalized: String, expectedText: String?, newText: String) {
        val client = requireStrictWriteClient()
        var currentEtag: String? = null
        val currentText = client.newCall(davRequest(path = normalized, method = "GET")).execute().use { response ->
            when (response.code) {
                404 -> null
                200 -> {
                    currentEtag = response.header("ETag")?.trim()?.takeIf { it.isNotEmpty() }
                    readResponseBytes(response, MAX_TEXT_BYTES).toString(Charsets.UTF_8)
                }
                else -> throw httpFailure("GET", normalized, response)
            }
        }
        if (currentText != expectedText) {
            throw IOException("CAS mismatch for $normalized: remote content changed concurrently")
        }
        val headers = LinkedHashMap<String, String>()
        if (expectedText == null) {
            headers["If-None-Match"] = "*"
        } else if (currentEtag != null) {
            headers["If-Match"] = currentEtag!!
        }
        val body = newText.toByteArray(Charsets.UTF_8)
            .toRequestBody("application/json; charset=utf-8".toMediaType())
        val request = davRequest(path = normalized, method = "PUT", headers = headers, body = body)
        client.newCall(request).execute().use { response ->
            if (response.code == 412) {
                throw IOException("CAS precondition failed (412) for $normalized")
            }
            if (!response.isSuccessful) throw httpFailure("PUT", normalized, response)
        }
        val verified = readTextStrict(normalized)
        if (verified != newText) {
            throw IOException("Read-back verification mismatch after PUT for $normalized")
        }
    }

    override fun settlePendingHeadRecoveryStrict(headPath: String): Boolean {
        val normalized = normalizedRemotePath(headPath)
        return headPublisher().settleRecovery(normalized)
    }

    private fun headPublisher() = WebDavTextPublisher(
        http = requireHttpClient().newBuilder().followRedirects(false).followSslRedirects(false).build(),
        url = { getPath(it).toHttpUrl() },
        authorization = authorizationHeader(),
        isValidHead = { FileSnapshotChainUtil.parseHead(it) != null },
        report = { message -> log { message } },
    )

    override fun deleteFileStrict(path: String) {
        deleteFileStrictInternal(path, resetEscalationOnSuccess = true)
    }

    private fun deleteFileStrictInternal(path: String, resetEscalationOnSuccess: Boolean) {
        val normalized = normalizedRemotePath(path)
        executeMetadataWithRetry("DELETE", normalized, resetEscalationOnSuccess = resetEscalationOnSuccess) {
            val request = davRequest(path = normalized, method = "DELETE")
            requireStrictWriteClient().newCall(request).execute().use { response ->
                if (response.code == 404) return@executeMetadataWithRetry
                if (!response.isSuccessful) throw httpFailure("DELETE", normalized, response)
            }
        }
    }

    override fun deleteDirRecursivelyStrict(dir: String) {
        val normalized = normalizedRemotePath(dir)
        require(normalized.isNotEmpty() && normalized != "/" && normalized.split('/').none { it == ".." || it == "." }) {
            "Refusing to recursively delete root or unsafe remote path: '$dir'"
        }
        invalidateDirCache(normalized)
        val entries = listEntriesStrict(normalized) ?: return
        entries.forEach { entry ->
            val child = "$normalized/${entry.name}"
            if (entry.isDirectory) deleteDirRecursivelyStrict(child) else deleteFileStrict(child)
        }
        executeMetadataWithRetry("DELETE", normalized) {
            val request = davRequest(path = normalized, method = "DELETE")
            requireStrictWriteClient().newCall(request).execute().use { response ->
                if (response.code == 404) return@executeMetadataWithRetry
                if (!response.isSuccessful) throw httpFailure("DELETE", normalized, response)
            }
        }
        invalidateDirCache(normalized)
    }

    private fun mkcolSingle(normalized: String): MkcolOutcome =
        executeMetadataWithRetry("MKCOL", normalized) {
            val request = davRequest(
                path = normalized,
                method = "MKCOL",
                body = ByteArray(0).toRequestBody(null),
            )
            requireStrictWriteClient().newCall(request).execute().use { response ->
                when {
                    response.isSuccessful -> MkcolOutcome.CREATED
                    response.code == 405 -> {
                        val existing = probeEntry(normalized)
                        if (existing != null && existing.isDirectory) {
                            MkcolOutcome.ALREADY_EXISTS
                        } else {
                            throw httpFailure("MKCOL", normalized, response)
                        }
                    }
                    response.code == 409 || response.code == 404 -> MkcolOutcome.MISSING_PARENT
                    else -> throw httpFailure("MKCOL", normalized, response)
                }
            }
        }

    private fun ensureDirLeafFirst(normalized: String) {
        if (normalized.isEmpty()) return
        if (normalized in knownExistingDirs) return
        val existing = probeEntry(normalized)
        if (existing != null) {
            if (!existing.isDirectory) {
                throw IOException("Remote path exists and is not a directory: $normalized")
            }
            recordExistingDir(normalized)
            return
        }
        when (mkcolSingle(normalized)) {
            MkcolOutcome.CREATED, MkcolOutcome.ALREADY_EXISTS -> {
                recordExistingDir(normalized)
                return
            }
            MkcolOutcome.MISSING_PARENT -> {
                val parent = parentRemotePath(normalized)
                if (parent.isEmpty()) {
                    throw IOException("WebDAV MKCOL failed for $normalized: parent does not exist at root")
                }
                invalidateDirCache(parent)
                ensureDirLeafFirst(parent)
                when (mkcolSingle(normalized)) {
                    MkcolOutcome.CREATED, MkcolOutcome.ALREADY_EXISTS -> recordExistingDir(normalized)
                    MkcolOutcome.MISSING_PARENT -> {
                        // 某些服务端在并发已建好目录时返回 409，再严格探测确认一次
                        val recheck = probeEntry(normalized)
                        if (recheck != null && recheck.isDirectory) {
                            recordExistingDir(normalized)
                        } else {
                            throw IOException("WebDAV MKCOL failed for $normalized after creating parent $parent")
                        }
                    }
                }
            }
        }
    }

    override fun mkdirsStrict(dir: String) {
        val normalized = normalizedRemotePath(dir)
        if (normalized.isEmpty()) return
        if (normalized in knownExistingDirs) return
        ensureDirLeafFirst(normalized)
    }
}
