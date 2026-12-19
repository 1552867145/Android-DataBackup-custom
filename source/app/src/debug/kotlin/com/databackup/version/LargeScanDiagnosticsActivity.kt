package com.databackup.version

import android.content.pm.ApplicationInfo
import android.os.Bundle
import android.os.SystemClock
import android.util.JsonReader
import android.widget.TextView
import androidx.appcompat.app.AppCompatActivity
import androidx.lifecycle.lifecycleScope
import com.xayah.core.rootservice.service.RemoteRootService
import com.xayah.core.rootservice.service.StrictFileTreeScanResult
import com.xayah.core.util.FileSnapshotChainUtil as Chain
import com.xayah.core.util.PackageSnapshotTreeValidation
import com.xayah.core.util.SnapshotScanDiskList
import com.xayah.core.util.SnapshotScanDiagnostics
import com.xayah.core.util.command.BaseUtil
import dagger.hilt.android.AndroidEntryPoint
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.json.JSONObject
import java.io.File
import java.security.MessageDigest
import javax.inject.Inject

/** Read-only Root scan of one fixed synthetic directory; no arbitrary paths or cloud operations. */
@AndroidEntryPoint
class LargeScanDiagnosticsActivity : AppCompatActivity() {
    @Inject lateinit var root: RemoteRootService
    @Volatile private var peakHeap = 0L
    @Volatile private var peakRss = 0L
    @Volatile private var stage = "initializing"

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        val view = TextView(this).apply { text = "Isolated 500,000-file scan verification" }
        setContentView(view)
        File(filesDir, REPORT).delete()
        lifecycleScope.launch {
            val sampler = launch(Dispatchers.IO) {
                while (true) {
                    sampleMemory()
                    File(filesDir, STATUS).writeText(JSONObject().put("stage", stage)
                        .put("peakAppHeapBytes", peakHeap).put("peakAppRssBytes", peakRss).toString())
                    delay(1000)
                }
            }
            val result = withContext(Dispatchers.IO) {
                runCatching {
                    check(applicationInfo.flags and ApplicationInfo.FLAG_DEBUGGABLE != 0) { "Debug build required" }
                    BaseUtil.initializeEnvironment(applicationContext)
                    runIsolated()
                }.getOrElse { JSONObject().put("ok", false).put("stage", stage).put("error", it.stackTraceToString()) }
            }
            sampler.cancelAndJoin()
            sampleMemory()
            result.put("peakAppHeapBytes", peakHeap).put("peakAppRssBytes", peakRss)
                .put("appHeapMaxBytes", Runtime.getRuntime().maxMemory())
            File(filesDir, REPORT).writeText(result.toString(2))
            view.text = result.toString(2)
            finish()
        }
    }

    private suspend fun runIsolated(): JSONObject {
        val started = SystemClock.elapsedRealtime()
        stage = "first-root-scan"
        val first = root.scanFileTreeStrictWithFilters(FIXTURE, emptyList(), emptyList())
        try {
            check(first.ok) { "First synthetic scan failed: ${first.error}" }
            val firstEntries = requireNotNull(first.snapshotEntries) { "First scan has no snapshot entries" }
            check(firstEntries is SnapshotScanDiskList) { "Production scan is not disk-backed" }
            val firstDiagnostic = statusRecord(root.getSnapshotScanDiagnostics())
            stage = "first-all-entry-check"
            val firstCheck = validateAll(first)
            stage = "stream-large-manifest"
            val manifest = File(cacheDir, "synthetic-large-manifest.json")
            val manifestReport = try {
                val base = Chain.SnapshotObject("synthetic-base", "user.tar", "0".repeat(32), 1,
                    listOf(Chain.ObjectPart("user.tar", 1)))
                val value = Chain.SnapshotManifest(snapshotId = "synthetic-large", dataType = "user",
                    createdAt = 1700000000000L, archivePrefix = "synthetic.package", compressionType = "TAR",
                    base = base, entries = firstEntries, ancestorIds = emptyList())
                manifest.bufferedWriter(Charsets.UTF_8, 64 * 1024).use { Chain.writeManifest(value, it) }
                val digest = MessageDigest.getInstance("SHA-256")
                manifest.inputStream().buffered().use { input ->
                    val buffer = ByteArray(64 * 1024)
                    while (true) { val n = input.read(buffer); if (n < 0) break; digest.update(buffer, 0, n) }
                }
                var count = 0
                JsonReader(manifest.bufferedReader()).use { input ->
                    input.beginObject()
                    while (input.hasNext()) {
                        if (input.nextName() == "entries") {
                            input.beginArray()
                            while (input.hasNext()) { input.skipValue(); count++ }
                            input.endArray()
                        } else input.skipValue()
                    }
                    input.endObject()
                }
                check(count == ENTRIES) { "Streamed manifest entries=$count expected=$ENTRIES" }
                JSONObject().put("bytes", manifest.length()).put("entries", count)
                    .put("sha256", digest.digest().joinToString("") { "%02x".format(it) })
            } finally { manifest.delete() }
            stage = "prior-index-root-scan"
            val second = root.scanFileTreeStrictWithFilters(FIXTURE, emptyList(), emptyList(), firstEntries)
            try {
                check(second.ok) { "Prior-index synthetic scan failed: ${second.error}" }
                stage = "second-all-entry-check"
                val secondCheck = validateAll(second)
                check(second.reusedFiles == FILES && second.hashedBytes == 0L) {
                    "Prior-index reuse mismatch: reused=${second.reusedFiles} hashBytes=${second.hashedBytes}"
                }
                stage = "complete"
                return JSONObject().put("ok", true).put("elapsedMs", SystemClock.elapsedRealtime() - started)
                    .put("fixture", "synthetic-500000-files").put("first", firstCheck).put("second", secondCheck)
                    .put("firstRoot", firstDiagnostic).put("secondRoot", statusRecord(root.getSnapshotScanDiagnostics()))
                    .put("manifest", manifestReport).put("cloudUploads", 0).put("cloudDeletes", 0)
                    .put("limits", "Empty synthetic files validate entry-count and memory pressure, not 60 GB content IO or live database consistency.")
            } finally { root.releaseSnapshotScan(second.snapshotEntries) }
        } finally { root.releaseSnapshotScan(first.snapshotEntries) }
    }

    private fun validateAll(result: StrictFileTreeScanResult): JSONObject {
        val entries = requireNotNull(result.snapshotEntries) { "Scan has no snapshot entries" }
        check(entries.size == ENTRIES) { "Entry count=${entries.size} expected=$ENTRIES" }
        PackageSnapshotTreeValidation.validate(entries)
        var files = 0
        var directories = 0
        var prior: String? = null
        for (entry in entries) {
            check(prior == null || prior!! < entry.path) { "Unsorted or duplicate path: ${entry.path}" }
            prior = entry.path
            check(entry.uid == 1000 && entry.gid == 1000 && entry.mtime == 1700000000L) { "Metadata mismatch: $entry" }
            when (entry.type) {
                Chain.EntryType.FILE -> {
                    check(entry.size == 0L && entry.mode == 0x1a0 && entry.contentSha256 == EMPTY_SHA) { "File mismatch: $entry" }
                    val number = entry.path.substringAfterLast("/file-").substringBefore('-').toInt()
                    check(number in 0 until FILES && entry.path.contains("/bucket-%04d/".format(number / 500))) { "Synthetic file identity mismatch: ${entry.path}" }
                    files++
                }
                Chain.EntryType.DIR -> { check(entry.mode == 0x1e8) { "Directory mode mismatch: $entry" }; directories++ }
                Chain.EntryType.SYMLINK -> error("Unexpected synthetic symlink: $entry")
            }
        }
        check(files == FILES && directories == 1003) { "Fixture mismatch: files=$files directories=$directories" }
        sampleMemory()
        return JSONObject().put("entries", entries.size).put("files", files).put("directories", directories)
            .put("checkedEveryEntry", true).put("diskBytes", (entries as SnapshotScanDiskList).diskBytes)
            .put("hashedBytes", result.hashedBytes).put("reusedFiles", result.reusedFiles)
    }

    private fun sampleMemory() {
        val runtime = Runtime.getRuntime()
        peakHeap = maxOf(peakHeap, runtime.totalMemory() - runtime.freeMemory())
        val rss = runCatching { File("/proc/self/status").useLines { lines ->
            lines.firstOrNull { it.startsWith("VmRSS:") }?.substringAfter(':')?.trim()
                ?.substringBefore(' ')?.toLong()?.times(1024L) ?: 0L
        } }.getOrDefault(0L)
        peakRss = maxOf(peakRss, rss)
    }

    private fun statusRecord(status: SnapshotScanDiagnostics) = JSONObject()
        .put("phase", status.phase).put("scanId", status.scanId).put("visitedEntries", status.visitedEntries)
        .put("emittedEntries", status.emittedEntries).put("outputBytes", status.outputBytes)
        .put("hashedBytes", status.hashedBytes).put("reusedFiles", status.reusedFiles)
        .put("heapUsedBytes", status.heapUsedBytes).put("heapMaxBytes", status.heapMaxBytes)
        .put("peakHeapBytes", status.peakHeapBytes).put("rssBytes", status.rssBytes)
        .put("peakRssBytes", status.peakRssBytes).put("nativeHeapBytes", status.nativeHeapBytes)
        .put("elapsedMs", status.elapsedMs).put("error", status.error ?: JSONObject.NULL)

    companion object {
        private const val FIXTURE = "/data/local/tmp/codex-scanfix-500k-20261219"
        private const val FILES = 500000
        private const val ENTRIES = 501003
        private const val REPORT = "large-scan-diagnostics.json"
        private const val STATUS = "large-scan-status.json"
        private const val EMPTY_SHA = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    }
}
