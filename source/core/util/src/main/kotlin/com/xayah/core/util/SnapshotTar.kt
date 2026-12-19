package com.xayah.core.util

import java.io.DataInputStream
import java.io.DataOutputStream
import java.io.File
import java.io.IOException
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
    data class MemberChange(
        val path: String,
        val expectedSize: Long,
        val actualSize: Long,
        val expectedSha256: String,
        val actualSha256: String,
    )
    data class VerificationResult(
        val verifiedMembers: Int,
        val verifiedBytes: Long,
        val changes: List<MemberChange>,
    ) {
        val matches: Boolean get() = changes.isEmpty()
        val ok: Boolean get() = matches
    }
    private val hashPattern = Regex("[a-f0-9]{64}")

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
        process(stream, plan, stage, collectChanges = false)
    }

    /**
     * Read-only archive inspection for a backup attempt. A changed payload is reported only after
     * the entire archive has passed the same structural checks as restore. Destinations are ignored.
     * The caller must re-scan the reported source paths; this report never changes a manifest.
     */
    fun verify(stream: InputStream, plan: InputStream): VerificationResult =
        process(stream, plan, null, collectChanges = true)

    /** Fresh package plans have canonical path order; one previous path replaces a full name set. */
    fun verifySortedPlan(stream: InputStream, plan: InputStream): VerificationResult =
        process(stream, plan, null, collectChanges = true, requireSortedMembers = true)

    private fun process(stream: InputStream, plan: InputStream, stage: File?, collectChanges: Boolean,
                        requireSortedMembers: Boolean = false): VerificationResult {
        val input = DataInputStream(stream.buffered(65536))
        val expected = DataInputStream(plan.buffered())
        val count = expected.readInt()
        require(count >= 0) { "Invalid tar replay member count: actual=$count expected=>=0" }
        val block = ByteArray(512)
        val buffer = ByteArray(65536)
        val sha = MessageDigest.getInstance("SHA-256")
        val changes = mutableListOf<MemberChange>()
        val seenPaths = if (requireSortedMembers) null else HashSet<String>()
        var previousPath: String? = null
        var verifiedBytes = 0L
        repeat(count) { index ->
            val member = Member(expected.readUTF(), expected.readLong(), expected.readUTF(), expected.readUTF().ifEmpty { null })
            require(safe(member.path) && member.size >= 0 && hashPattern.matches(member.sha256)) {
                "Invalid tar replay member: index=$index path=${member.path} size=${member.size} sha256=${member.sha256}"
            }
            if (requireSortedMembers) {
                require(previousPath == null || previousPath!! < member.path) {
                    "Unsorted or duplicate tar replay member: index=$index path=${member.path} previous=$previousPath"
                }
                previousPath = member.path
            } else require(seenPaths!!.add(member.path)) { "Duplicate tar replay member: index=$index path=${member.path}" }
            try {
                input.readFully(block)
                verifyHeader(block)
                val longName = if (block[156] == 'L'.code.toByte()) {
                    require(string(block, 0, 100) == "././@LongLink") { "Invalid GNU long-name header: path=${member.path} actual=${string(block, 0, 100)}" }
                    val size = size(block)
                    require(size in 2..4097) { "Invalid GNU long-name size: path=${member.path} actual=$size expected=2..4097" }
                    val data = ByteArray(size.toInt())
                    input.readFully(data)
                    require(data.last() == 0.toByte()) { "Unterminated GNU long name: path=${member.path} size=$size" }
                    padding(input, size, buffer)
                    input.readFully(block)
                    verifyHeader(block)
                    string(data, 0, data.size)
                } else null
                require(block[156].toInt() == 0 || block[156] == '0'.code.toByte()) { "Unexpected tar member type: path=${member.path} actual=${block[156].toInt()}" }
                val path = longName ?: string(block, 0, 100)
                require(path == member.path && safe(path)) { "Unexpected tar member: path=$path expected=${member.path} safe=${safe(path)}" }
                val actualSize = size(block)
                if (!collectChanges) require(actualSize == member.size) { "Tar size mismatch: path=$path actual=$actualSize expected=${member.size}" }

                val output = if (collectChanges) null else member.destination?.let { dest ->
                    require(stage != null && safe(dest)) { "Invalid tar destination: path=$path destination=$dest stage=$stage safe=${safe(dest)}" }
                    // stage is freshly created, root-private and contains no symlinks until replay is complete.
                    val target = File(stage, dest)
                    val parent = requireNotNull(target.parentFile) { "Missing tar destination parent: path=$path destination=$target" }
                    // Check before mkdirs: an existing symlink ancestor must never cause writes outside stage.
                    require(parent.canonicalFile == parent.absoluteFile) { "Unsafe tar destination parent: path=$path destination=$target canonical=${parent.canonicalFile}" }
                    check(parent.isDirectory || parent.mkdirs()) { "Cannot create tar destination parent: path=$path destination=$target parent=$parent" }
                    require(parent.canonicalFile == parent.absoluteFile && target.createNewFile()) { "Unsafe or duplicate tar destination: path=$path destination=$target canonical=${parent.canonicalFile}" }
                    target.outputStream()
                }
                sha.reset()
                output.use {
                    var remaining = actualSize
                    while (remaining > 0) {
                        val n = minOf(buffer.size.toLong(), remaining).toInt()
                        input.readFully(buffer, 0, n)
                        sha.update(buffer, 0, n)
                        it?.write(buffer, 0, n)
                        remaining -= n
                    }
                }
                val actualHash = sha.digest().hex()
                if (collectChanges) {
                    if (actualSize != member.size || actualHash != member.sha256) {
                        changes += MemberChange(path, member.size, actualSize, member.sha256, actualHash)
                    }
                } else require(actualHash == member.sha256) { "File SHA-256 mismatch: path=$path actual=$actualHash expected=${member.sha256}" }
                verifiedBytes = Math.addExact(verifiedBytes, actualSize)
                padding(input, actualSize, buffer)
            } catch (failure: IOException) {
                throw IOException("Invalid tar data: memberIndex=$index path=${member.path} reason=${failure.message ?: failure.javaClass.simpleName}", failure)
            } catch (failure: IllegalArgumentException) {
                throw IllegalArgumentException("Invalid tar member: memberIndex=$index path=${member.path} reason=${failure.message}", failure)
            }
        }
        require(expected.read() == -1) { "Unexpected extra tar replay plan data: expectedMembers=$count" }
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
            require(trailing <= 10240 && (0 until read).all { buffer[it] == 0.toByte() }) { "Invalid trailing tar padding: bytes=$trailing lastRead=$read expected=at most 10240 zero bytes" }
        }
        require(trailing % 512 == 0) { "Unaligned trailing tar padding: bytes=$trailing expected=multiple of 512" }
        return VerificationResult(count, verifiedBytes, changes)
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
        require((0 until pad).all { buffer[it] == 0.toByte() }) { "Nonzero tar member padding: size=$size paddingBytes=$pad" }
    }

    private fun string(bytes: ByteArray, offset: Int, length: Int): String {
        var end = offset
        while (end < offset + length && bytes[end].toInt() != 0) end++
        require((end until offset + length).all { bytes[it].toInt() == 0 }) { "Invalid tar string padding: offset=$offset length=$length terminator=$end" }
        return Charsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes, offset, end - offset)).toString()
    }

    private fun octal(bytes: ByteArray, offset: Int, length: Int): Long {
        val value = String(bytes, offset, length, Charsets.US_ASCII).trim(' ', '\u0000')
        require(value.isNotEmpty() && value.all { it in '0'..'7' }) { "Invalid tar octal field: offset=$offset length=$length actual=$value" }
        return value.toLong(8)
    }

    private fun size(bytes: ByteArray): Long {
        if (bytes[124].toInt() != -128) return octal(bytes, 124, 12)
        // GNU base-256 size for files over 8 GiB.
        require((125..127).all { bytes[it].toInt() == 0 }) { "Tar base-256 size exceeds signed 64-bit range: prefix=${bytes.slice(124..127)}" }
        return ByteBuffer.wrap(bytes, 128, 8).long.also { require(it >= 0) { "Negative tar base-256 size: actual=$it" } }
    }

    private fun verifyHeader(bytes: ByteArray) {
        val sum = bytes.indices.sumOf { if (it in 148..155) 32L else (bytes[it].toInt() and 255).toLong() }
        require(octal(bytes, 148, 8) == sum) { "Invalid tar checksum: actual=${octal(bytes, 148, 8)} expected=$sum" }
        require(string(bytes, 257, 8) == "ustar  ") { "Unknown tar format: actual=${string(bytes, 257, 8)}" }
        require((157..256).all { bytes[it].toInt() == 0 }) { "Tar links are forbidden: path=${string(bytes, 0, 100)}" }
        require((345..511).all { bytes[it].toInt() == 0 }) { "Extended tar header is forbidden: path=${string(bytes, 0, 100)}" }
    }
}
