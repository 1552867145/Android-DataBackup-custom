package com.xayah.core.util

import com.github.luben.zstd.ZstdInputStream
import com.github.luben.zstd.ZstdOutputStream
import java.io.BufferedWriter
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.InputStream
import java.io.InputStreamReader
import java.io.OutputStream
import java.io.OutputStreamWriter
import java.io.PushbackInputStream
import java.io.Reader
import java.io.Writer
import java.nio.charset.CodingErrorAction

/**
 * Transparent Zstandard compression for snapshot manifests.
 *
 * - New manifests are written as standard Zstandard frames (magic bytes `28 B5 2F FD`).
 * - Readers peek the first 4 bytes: if they match the Zstandard magic number, the stream is
 *   decompressed via [ZstdInputStream]; otherwise it is read as plain UTF-8 JSON for full
 *   backward compatibility with legacy uncompressed manifests.
 */
object ManifestCompression {
    const val CONTENT_TYPE_ZSTD = "application/zstd"
    const val DEFAULT_COMPRESSION_LEVEL = 3
    private const val BUFFER_BYTES = 64 * 1024

    // Standard Zstandard frame magic number (little-endian 0xFD2FB528).
    private val ZSTD_MAGIC = byteArrayOf(0x28, 0xB5.toByte(), 0x2F, 0xFD.toByte())

    fun isZstdMagic(bytes: ByteArray, length: Int = bytes.size): Boolean {
        if (length < ZSTD_MAGIC.size) return false
        for (i in ZSTD_MAGIC.indices) {
            if (bytes[i] != ZSTD_MAGIC[i]) return false
        }
        return true
    }

    /**
     * Wraps [input] so that Zstandard-compressed payloads are transparently decompressed while
     * legacy uncompressed UTF-8 JSON payloads are passed through unchanged.
     */
    fun openDecodedInputStream(input: InputStream): InputStream {
        val pushback = PushbackInputStream(input, ZSTD_MAGIC.size)
        val header = ByteArray(ZSTD_MAGIC.size)
        var read = 0
        try {
            while (read < header.size) {
                val n = pushback.read(header, read, header.size - read)
                if (n <= 0) break
                read += n
            }
            if (read > 0) {
                pushback.unread(header, 0, read)
            }
            return if (isZstdMagic(header, read)) {
                ZstdInputStream(pushback)
            } else {
                pushback
            }
        } catch (t: Throwable) {
            runCatching { pushback.close() }.onFailure { t.addSuppressed(it) }
            throw t
        }
    }

    fun openDecodedReader(input: InputStream, strictUtf8: Boolean = false): Reader {
        val decoded = openDecodedInputStream(input)
        return if (strictUtf8) {
            val decoder = Charsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)
            InputStreamReader(decoded, decoder)
        } else {
            InputStreamReader(decoded, Charsets.UTF_8)
        }
    }

    fun writeCompressedUtf8(
        output: OutputStream,
        level: Int = DEFAULT_COMPRESSION_LEVEL,
        producer: (Writer) -> Unit,
    ) {
        ZstdOutputStream(output, level).use { zstdOut ->
            BufferedWriter(OutputStreamWriter(zstdOut, Charsets.UTF_8), BUFFER_BYTES).use(producer)
        }
    }

    fun compressBytes(bytes: ByteArray, level: Int = DEFAULT_COMPRESSION_LEVEL): ByteArray {
        val out = ByteArrayOutputStream()
        ZstdOutputStream(out, level).use { zstdOut ->
            zstdOut.write(bytes)
        }
        return out.toByteArray()
    }

    fun decompressIfCompressed(bytes: ByteArray): ByteArray {
        if (!isZstdMagic(bytes)) return bytes
        return openDecodedInputStream(ByteArrayInputStream(bytes)).use { it.readBytes() }
    }
}
