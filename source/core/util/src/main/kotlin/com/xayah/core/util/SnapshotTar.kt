package com.xayah.core.util

import java.io.DataInputStream
import java.io.DataOutputStream
import java.io.File
import java.io.InputStream
import java.io.OutputStream
import java.nio.ByteBuffer
import java.security.MessageDigest

/**
 * Restricted GNU tar used by package snapshots. Only regular files and GNU long names are valid.
 * Destination names come exclusively from the replay plan. The tar never creates links or sets modes.
 */
object SnapshotTar {
    data class Member(val path: String, val size: Long, val sha256: String, val destination: String?)

    // A descriptor avoids Binder's transaction size limit for large file lists.
    fun writePlan(output: OutputStream, members: List<Member>) {
        DataOutputStream(output.buffered()).use { out ->
            out.writeInt(members.size)
            members.forEach {
                out.writeUTF(it.path)
                out.writeLong(it.size)
                out.writeUTF(it.sha256)
                out.writeUTF(it.destination.orEmpty())
            }
        }
    }

    fun extract(stream: InputStream, plan: InputStream, stage: File?) {
        val input = DataInputStream(stream.buffered(65536))
        val expected = DataInputStream(plan.buffered())
        val count = expected.readInt()
        require(count >= 0)
        val block = ByteArray(512)
        val buffer = ByteArray(65536)
        val sha = MessageDigest.getInstance("SHA-256")
        repeat(count) {
            val member = Member(expected.readUTF(), expected.readLong(), expected.readUTF(), expected.readUTF().ifEmpty { null })
            input.readFully(block)
            verifyHeader(block)
            val longName = if (block[156] == 'L'.code.toByte()) {
                require(string(block, 0, 100) == "././@LongLink")
                val size = size(block)
                require(size in 2..4097)
                val data = ByteArray(size.toInt())
                input.readFully(data)
                require(data.last() == 0.toByte())
                padding(input, size, buffer)
                input.readFully(block)
                verifyHeader(block)
                string(data, 0, data.size)
            } else null
            require(block[156].toInt() == 0 || block[156] == '0'.code.toByte()) { "Unexpected tar member type" }
            val path = longName ?: string(block, 0, 100)
            require(path == member.path && safe(path)) { "Unexpected tar member: $path" }
            require(size(block) == member.size && member.size >= 0) { "Size mismatch: $path" }

            val output = member.destination?.let { dest ->
                require(stage != null && safe(dest))
                // stage is freshly created, root-private and contains no symlinks until replay is complete.
                val target = File(stage, dest)
                val parent = requireNotNull(target.parentFile)
                check(parent.isDirectory || parent.mkdirs())
                require(parent.canonicalFile == parent.absoluteFile && target.createNewFile()) { "Unsafe or duplicate destination" }
                target.outputStream()
            }
            sha.reset()
            output.use {
                var remaining = member.size
                while (remaining > 0) {
                    val n = minOf(buffer.size.toLong(), remaining).toInt()
                    input.readFully(buffer, 0, n)
                    sha.update(buffer, 0, n)
                    it?.write(buffer, 0, n)
                    remaining -= n
                }
            }
            require(sha.digest().hex() == member.sha256) { "File SHA-256 mismatch: $path" }
            padding(input, member.size, buffer)
        }
        require(expected.read() == -1)
        // Two end blocks, optionally followed by GNU record padding. Never accept a second archive.
        repeat(2) {
            input.readFully(block)
            require(block.all { it == 0.toByte() }) { "Unexpected trailing tar member" }
        }
        var trailing = 0
        while (true) {
            val read = input.read(buffer)
            if (read < 0) break
            trailing += read
            require(trailing <= 10240 && (0 until read).all { buffer[it] == 0.toByte() })
        }
        require(trailing % 512 == 0)
    }

    private fun safe(path: String) = FileSnapshotChainUtil.isSafeRelativePath(path)

    private fun ByteArray.hex() = buildString(size * 2) {
        val digits = "0123456789abcdef"
        for (byte in this@hex) {
            append(digits[(byte.toInt() ushr 4) and 15])
            append(digits[byte.toInt() and 15])
        }
    }

    private fun padding(input: DataInputStream, size: Long, buffer: ByteArray) {
        val pad = ((512 - size % 512) % 512).toInt()
        input.readFully(buffer, 0, pad)
        require((0 until pad).all { buffer[it] == 0.toByte() })
    }

    private fun string(bytes: ByteArray, offset: Int, length: Int): String {
        var end = offset
        while (end < offset + length && bytes[end].toInt() != 0) end++
        require((end until offset + length).all { bytes[it].toInt() == 0 })
        return Charsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes, offset, end - offset)).toString()
    }

    private fun octal(bytes: ByteArray, offset: Int, length: Int): Long {
        val value = String(bytes, offset, length, Charsets.US_ASCII).trim(' ', '\u0000')
        require(value.isNotEmpty() && value.all { it in '0'..'7' })
        return value.toLong(8)
    }

    private fun size(bytes: ByteArray): Long {
        if (bytes[124].toInt() != -128) return octal(bytes, 124, 12)
        // GNU base-256 size for files over 8 GiB.
        require((125..127).all { bytes[it].toInt() == 0 })
        return ByteBuffer.wrap(bytes, 128, 8).long.also { require(it >= 0) }
    }

    private fun verifyHeader(bytes: ByteArray) {
        val sum = bytes.indices.sumOf { if (it in 148..155) 32L else (bytes[it].toInt() and 255).toLong() }
        require(octal(bytes, 148, 8) == sum) { "Invalid tar checksum" }
        require(string(bytes, 257, 8) == "ustar  ") { "Unknown tar format" }
        require((157..256).all { bytes[it].toInt() == 0 }) { "Tar links are forbidden" }
        require((345..511).all { bytes[it].toInt() == 0 }) { "Extended tar header is forbidden" }
    }
}
