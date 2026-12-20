package com.xayah.core.rootservice.impl

import java.io.File
import java.io.InputStream
import java.util.concurrent.FutureTask

internal object SnapshotDecompressor {
    // Keep stderr out of the tar stream. Close the producer even if validation stops mid-object.
    fun decompress(binary: File, source: InputStream, consume: (InputStream) -> Unit) {
        val process = ProcessBuilder(binary.path, "-q", "-d", "-c").start()
        val writer = FutureTask { process.outputStream.use { source.copyTo(it, 65536) } }
        val writerThread = Thread(writer, "snapshot-decompress-in").apply { isDaemon = true; start() }
        val stderrSnippet = StringBuilder()
        val stderrThread = Thread({
            runCatching {
                process.errorStream.use { err ->
                    val buffer = ByteArray(4096)
                    while (true) {
                        val read = err.read(buffer)
                        if (read < 0) break
                        if (stderrSnippet.length < 1024) {
                            stderrSnippet.append(String(buffer, 0, read, Charsets.UTF_8).take(1024 - stderrSnippet.length))
                        }
                    }
                }
            }
        }, "snapshot-decompress-err").apply { isDaemon = true; start() }
        try {
            process.inputStream.use(consume)
            writer.get()
            val exitCode = process.waitFor()
            runCatching { stderrThread.join(1000) }
            check(exitCode == 0) {
                val detail = stderrSnippet.toString().trim()
                if (detail.isEmpty()) "Snapshot decompression failed (exit=$exitCode)"
                else "Snapshot decompression failed (exit=$exitCode): $detail"
            }
        } finally {
            runCatching { source.close() }
            writer.cancel(true)
            writerThread.interrupt()
            process.destroy()
            if (process.isAlive) {
                runCatching { process.destroyForcibly() }
            }
            runCatching { stderrThread.join(500) }
        }
    }
}
