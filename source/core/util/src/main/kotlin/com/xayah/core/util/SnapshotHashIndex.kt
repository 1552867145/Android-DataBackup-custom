package com.xayah.core.util

import com.xayah.core.util.FileSnapshotChainUtil as Chain
import java.io.DataInputStream
import java.io.DataOutputStream
import java.io.InputStream
import java.io.OutputStream

interface SnapshotHashLookup {
    fun lookup(path: String, size: Long, mtime: Long, dev: Long, inode: Long, nanos: Long = -1L): String?
}

/** Short-lived, per-tree index. No persistent state to invalidate after a failed publish. */
class SnapshotHashIndex private constructor(
    private val byPath: Map<String, Fingerprint>,
    private val byIdentity: Map<Pair<Long, Long>, Fingerprint?>,
) : SnapshotHashLookup {
    data class Record(val path: String, val size: Long, val mtime: Long, val dev: Long,
        val inode: Long, val nanos: Long, val hash: String)
    private data class Fingerprint(
        val size: Long, val mtime: Long, val dev: Long, val inode: Long, val nanos: Long, val hash: String,
    )

    override fun lookup(path: String, size: Long, mtime: Long, dev: Long, inode: Long, nanos: Long): String? {
        // A unique identity permits a rename without rereading a large file. Never guess
        // among hard links or when the same path now points at a different inode.
        val old = byPath[path] ?: byIdentity[dev to inode] ?: return null
        return old.hash.takeIf { dev >= 0 && inode > 0 && old.dev == dev && old.inode == inode &&
            old.size == size && old.mtime == mtime && (old.nanos < 0 || old.nanos == nanos) }
    }

    companion object {
        val EMPTY = SnapshotHashIndex(emptyMap(), emptyMap())
        private val validHash = Regex("[0-9a-f]{64}")

        /** Invalidate hard-link aliases too: identity fallback must never undo an explicit rescan. */
        fun reusableEntries(previous: List<Chain.SnapshotEntry>, forcedPaths: Set<String>): List<Chain.SnapshotEntry> {
            if (forcedPaths.isEmpty()) return previous
            val forcedIdentities = previous.asSequence().filter { it.path in forcedPaths && it.dev >= 0 && it.inode > 0 }
                .map { it.dev to it.inode }.toSet()
            return previous.filterNot { it.path in forcedPaths || (it.dev to it.inode) in forcedIdentities }
        }

        // Never pass a large manifest as a Binder argument. Send only reusable regular file records.
        fun write(output: OutputStream, previous: List<Chain.SnapshotEntry>, forcedPaths: Set<String> = emptySet()) {
            val forcedIdentities = if (forcedPaths.isEmpty()) emptySet() else previous.asSequence()
                .filter { it.path in forcedPaths && it.dev >= 0 && it.inode > 0 }
                .map { it.dev to it.inode }.toSet()
            DataOutputStream(output.buffered()).use { out ->
                for (entry in previous) {
                    if (entry.path in forcedPaths || (entry.dev to entry.inode) in forcedIdentities) continue
                    val hash = entry.contentSha256 ?: continue
                    if (entry.type != Chain.EntryType.FILE || entry.dev < 0 || entry.inode <= 0 ||
                        !validHash.matches(hash)) continue
                    out.writeUTF(entry.path)
                    out.writeLong(entry.size)
                    out.writeLong(entry.mtime)
                    out.writeLong(entry.dev)
                    out.writeLong(entry.inode)
                    out.writeLong(entry.mtimeNanos)
                    out.writeUTF(hash)
                }
                out.writeUTF("")
            }
        }

        /** Disk-backed consumers insert one record at a time; this parser retains no maps. */
        fun readRecords(input: InputStream, onRecord: (Record) -> Unit) {
            DataInputStream(input.buffered()).use { data ->
                while (true) {
                    val path = data.readUTF()
                    if (path.isEmpty()) break
                    val record = Record(path, data.readLong(), data.readLong(), data.readLong(),
                        data.readLong(), data.readLong(), data.readUTF())
                    require(validHash.matches(record.hash)) { "Invalid snapshot hash index: path=$path hash=${record.hash}" }
                    onRecord(record)
                }
                require(data.read() == -1) { "Trailing snapshot hash index content" }
            }
        }

        fun read(input: InputStream): SnapshotHashIndex {
            val index = HashMap<String, Fingerprint>()
            val identities = HashMap<Pair<Long, Long>, Fingerprint?>()
            readRecords(input) { value ->
                val record = Fingerprint(value.size, value.mtime, value.dev, value.inode, value.nanos, value.hash)
                require(index.put(value.path, record) == null) { "Duplicate snapshot hash index path: ${value.path}" }
                val identity = record.dev to record.inode
                identities[identity] = if (identity in identities) null else record
            }
            return SnapshotHashIndex(index, identities)
        }
    }
}
