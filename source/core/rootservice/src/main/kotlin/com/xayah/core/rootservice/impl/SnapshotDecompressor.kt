package com.xayah.core.rootservice.impl

import java.io.File
import java.io.InputStream
import java.util.concurrent.FutureTask

internal object SnapshotDecompressor {
    // Keep stderr out of the tar stream. Close the producer even if validation stops mid-object.
    fun decompress(binary: File, source: InputStream, consume: (InputStream) -> Unit) {
        val process = ProcessBuilder(binary.path, "-q", "-d", "-c").start()
        val writer = FutureTask { process.outputStream.use { source.copyTo(it, 65536) } }
        Thread(writer, "snapshot-zstd-in").apply { isDaemon = true }.start()
        Thread({
            runCatching { process.errorStream.use { err ->
                val buffer = ByteArray(4096)
                while (err.read(buffer) >= 0) Unit
            } }
        }, "snapshot-zstd-errors").apply { isDaemon = true }.start()
        try {
            process.inputStream.use(consume)
            writer.get()
            check(process.waitFor() == 0) { "Snapshot decompression failed" }
        } finally {
            process.destroy()
            source.close()
            writer.cancel(true)
        }
    }
}
