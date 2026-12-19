package com.xayah.core.rootservice.impl

import android.os.Debug
import android.os.Process
import android.os.SystemClock
import android.util.Log
import com.google.gson.Gson
import java.io.File
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference

/** One small durable record. Querying it never acquires the long-running scan lock. */
internal class SnapshotScanDiagnostics(private val directory: File) {
    data class State(
        val scanId: String = "", val root: String = "", val phase: String = "idle", val lastPath: String = "",
        val visitedEntries: Long = 0L, val emittedEntries: Long = 0L, val hashedBytes: Long = 0L,
        val reusedFiles: Int = 0, val skippedSpecialFiles: Int = 0, val outputBytes: Long = 0L,
        val indexRecords: Long = 0L, val heapUsedBytes: Long = 0L, val heapMaxBytes: Long = 0L,
        val peakHeapBytes: Long = 0L, val rssBytes: Long = 0L, val peakRssBytes: Long = 0L,
        val nativeHeapBytes: Long = 0L, val elapsedMs: Long = 0L, val pid: Int = 0,
        val updatedAt: Long = 0L, val error: String? = null,
    )
    private val gson = Gson()
    private val file = File(directory, "databackup-last-snapshot-scan.json")
    private val temporary = File(directory, "databackup-last-snapshot-scan.json.tmp")
    private val current = AtomicReference(runCatching {
        if (file.isFile && file.length() <= 64 * 1024L) gson.fromJson(file.readText(), State::class.java) else null
    }.getOrNull() ?: State())
    private var started = 0L
    private var nextUpdate = 0L
    private var heapPeak = 0L
    private var rssPeak = 0L

    fun snapshot(): State = current.get()

    fun begin(root: String) {
        started = SystemClock.elapsedRealtime()
        nextUpdate = 0L
        heapPeak = 0L
        rssPeak = 0L
        current.set(State(scanId = UUID.randomUUID().toString(), root = root))
        update("begin", force = true)
    }

    fun progress(progress: SnapshotFileScanner.Progress, outputBytes: Long) {
        update(progress.phase, progress.lastPath, progress.visitedEntries, progress.emittedEntries,
            progress.hashedBytes, progress.reusedFiles, progress.skippedSpecialFiles, outputBytes)
    }

    fun index(records: Long) { update("read-prior-index", indexRecords = records) }

    fun finish(ok: Boolean, outputBytes: Long, error: String?) {
        update(if (ok) "complete" else "failed", outputBytes = outputBytes,
            error = error?.take(12 * 1024), force = true)
    }

    fun update(
        phase: String, lastPath: String = current.get().lastPath,
        visitedEntries: Long = current.get().visitedEntries, emittedEntries: Long = current.get().emittedEntries,
        hashedBytes: Long = current.get().hashedBytes, reusedFiles: Int = current.get().reusedFiles,
        skippedSpecialFiles: Int = current.get().skippedSpecialFiles,
        outputBytes: Long = current.get().outputBytes, indexRecords: Long = current.get().indexRecords,
        error: String? = null, force: Boolean = false,
    ) {
        val runtime = Runtime.getRuntime()
        val heap = runtime.totalMemory() - runtime.freeMemory()
        heapPeak = maxOf(heapPeak, heap)
        val now = SystemClock.elapsedRealtime()
        if (!force && now < nextUpdate) return
        nextUpdate = now + 2000L
        val rss = runCatching {
            File("/proc/self/status").bufferedReader().useLines { lines ->
                lines.firstOrNull { it.startsWith("VmRSS:") }?.substringAfter(':')?.trim()
                    ?.substringBefore(' ')?.toLongOrNull()?.times(1024L) ?: 0L
            }
        }.getOrDefault(0L)
        rssPeak = maxOf(rssPeak, rss)
        val old = current.get()
        val value = old.copy(phase = phase, lastPath = lastPath.take(4096), visitedEntries = visitedEntries,
            emittedEntries = emittedEntries, hashedBytes = hashedBytes, reusedFiles = reusedFiles,
            skippedSpecialFiles = skippedSpecialFiles, outputBytes = outputBytes, indexRecords = indexRecords,
            heapUsedBytes = heap, heapMaxBytes = runtime.maxMemory(), peakHeapBytes = heapPeak,
            rssBytes = rss, peakRssBytes = rssPeak, nativeHeapBytes = Debug.getNativeHeapAllocatedSize(),
            elapsedMs = now - started, pid = Process.myPid(), updatedAt = System.currentTimeMillis(), error = error)
        current.set(value)
        Log.i("SnapshotRoot", "Snapshot progress: " + gson.toJson(value))
        runCatching {
            temporary.outputStream().bufferedWriter(Charsets.UTF_8).use { gson.toJson(value, it) }
            check(temporary.renameTo(file)) { "Cannot publish snapshot diagnostic record" }
        }.onFailure { Log.w("SnapshotRoot", "Snapshot diagnostic persistence failed", it) }
    }
}
