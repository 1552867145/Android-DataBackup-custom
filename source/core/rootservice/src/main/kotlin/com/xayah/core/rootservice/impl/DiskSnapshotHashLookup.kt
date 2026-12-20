package com.xayah.core.rootservice.impl

import android.database.sqlite.SQLiteDatabase
import android.util.Log
import com.xayah.core.util.SnapshotHashIndex
import com.xayah.core.util.SnapshotHashLookup
import java.io.Closeable
import java.io.File
import java.io.InputStream

/**
 * Closeable hash lookup used by RootService snapshot scans.
 *
 * Prefers an ephemeral SQLite disk index with a fixed 4 MiB page cache (no per-tree HashMaps).
 * On Android 13+ RootService processes where [SQLiteDatabase.openOrCreateDatabase] fails
 * (e.g. AMS throws SecurityException when SQLiteCompatibilityWalFlags queries Settings.Global),
 * degrades gracefully to a bounded in-memory index, or to full SHA-256 recomputation if the
 * record count exceeds the in-memory cap or if loading fails.
 */
internal interface CloseableSnapshotHashLookup : SnapshotHashLookup, Closeable

internal class DiskSnapshotHashLookup private constructor(
    private val file: File,
    private val database: SQLiteDatabase,
) : CloseableSnapshotHashLookup {
    private var closed = false
    private var degraded = false

    init {
        try {
            // journal_mode is a row-returning statement and cannot use Android execSQL.
            database.rawQuery("PRAGMA journal_mode=DELETE", null).use { cursor ->
                check(cursor.moveToFirst() && cursor.getString(0).equals("delete", ignoreCase = true)) {
                    "Snapshot hash index SQLite journal_mode=DELETE was not applied"
                }
            }
            database.execSQL("PRAGMA synchronous=OFF")
            database.execSQL("PRAGMA temp_store=FILE")
            database.execSQL("PRAGMA cache_size=-4096")
            database.execSQL("CREATE TABLE fingerprints(path TEXT PRIMARY KEY, size INTEGER, mtime INTEGER, dev INTEGER, inode INTEGER, nanos INTEGER, hash TEXT) WITHOUT ROWID")
        } catch (failure: Throwable) {
            try { close() } catch (cleanup: Throwable) { failure.addSuppressed(cleanup) }
            throw failure
        }
    }

    private fun load(input: InputStream, progress: (Long) -> Unit) {
        val insert = database.compileStatement("INSERT INTO fingerprints VALUES(?,?,?,?,?,?,?)")
        var records = 0L
        database.beginTransaction()
        try {
            SnapshotHashIndex.readRecords(input) { record ->
                insert.clearBindings()
                insert.bindString(1, record.path)
                insert.bindLong(2, record.size)
                insert.bindLong(3, record.mtime)
                insert.bindLong(4, record.dev)
                insert.bindLong(5, record.inode)
                insert.bindLong(6, record.nanos)
                insert.bindString(7, record.hash)
                insert.executeInsert()
                records++
                if (records % 1000L == 0L) progress(records)
            }
            database.setTransactionSuccessful()
        } finally {
            database.endTransaction()
            insert.close()
        }
        // The identity index itself is built using SQLite's on-disk temporary store.
        database.execSQL("CREATE INDEX fingerprint_identity ON fingerprints(dev,inode)")
        progress(records)
    }

    override fun lookup(path: String, size: Long, mtime: Long, dev: Long, inode: Long, nanos: Long): String? {
        if (degraded || closed || dev < 0L || inode <= 0L) return null
        return try {
            database.rawQuery("SELECT size,mtime,dev,inode,nanos,hash FROM fingerprints WHERE path=? LIMIT 1", arrayOf(path)).use { cursor ->
                if (cursor.moveToFirst()) {
                    return if (cursor.getLong(0) == size && cursor.getLong(1) == mtime &&
                        cursor.getLong(2) == dev && cursor.getLong(3) == inode &&
                        (cursor.getLong(4) < 0L || cursor.getLong(4) == nanos)) cursor.getString(5) else null
                }
            }
            database.rawQuery("SELECT size,mtime,nanos,hash FROM fingerprints WHERE dev=? AND inode=? LIMIT 2", arrayOf(dev.toString(), inode.toString())).use { cursor ->
                if (!cursor.moveToFirst()) return null
                val matching = cursor.getLong(0) == size && cursor.getLong(1) == mtime &&
                    (cursor.getLong(2) < 0L || cursor.getLong(2) == nanos)
                val hash = cursor.getString(3)
                // Multiple hard-link names make identity reuse ambiguous, exactly as the old index.
                if (cursor.moveToNext()) return null
                if (matching) hash else null
            }
        } catch (_: android.database.sqlite.SQLiteException) {
            // M16: degrade gracefully to full SHA-256 recomputation if the ephemeral index is corrupted.
            degraded = true
            null
        }
    }

    override fun close() {
        if (!closed) {
            closed = true
            try {
                database.close()
            } finally {
                deleteDatabaseQuietly(file)
            }
        }
    }

    companion object {
        private const val TAG = "SnapshotHashLookup"
        private const val PREFIX = "databackup-scan-index-"
        internal const val DEFAULT_MAX_IN_MEMORY_FALLBACK_RECORDS = 50_000

        private val EMPTY_CLOSEABLE: CloseableSnapshotHashLookup = object : CloseableSnapshotHashLookup {
            override fun lookup(path: String, size: Long, mtime: Long, dev: Long, inode: Long, nanos: Long): String? = null
            override fun close() = Unit
        }

        private fun deleteDatabaseQuietly(file: File) {
            runCatching { SQLiteDatabase.deleteDatabase(file) }
            runCatching { file.delete() }
            runCatching { File("${file.path}-journal").delete() }
            runCatching { File("${file.path}-wal").delete() }
            runCatching { File("${file.path}-shm").delete() }
        }

        /** Call only while the Root scan lock is held: no active scan index can be removed. */
        fun cleanAbandoned(directory: File) {
            directory.listFiles { _, name -> name.startsWith(PREFIX) }?.forEach { deleteDatabaseQuietly(it) }
        }

        fun read(directory: File, input: InputStream, progress: (Long) -> Unit): CloseableSnapshotHashLookup =
            readInternal(
                directory = directory,
                input = input,
                progress = progress,
                maxInMemoryRecords = DEFAULT_MAX_IN_MEMORY_FALLBACK_RECORDS,
                openDatabase = { file -> SQLiteDatabase.openOrCreateDatabase(file, null) },
            )

        internal fun readInternal(
            directory: File,
            input: InputStream,
            progress: (Long) -> Unit,
            maxInMemoryRecords: Int = DEFAULT_MAX_IN_MEMORY_FALLBACK_RECORDS,
            openDatabase: (File) -> SQLiteDatabase,
        ): CloseableSnapshotHashLookup {
            val file = try {
                File.createTempFile(PREFIX, ".db", directory)
            } catch (failure: Throwable) {
                logWarn("Failed to create temp SQLite index file; falling back to bounded in-memory lookup", failure)
                return readBoundedInMemory(input, progress, maxInMemoryRecords)
            }

            val index = try {
                val db = openDatabase(file)
                DiskSnapshotHashLookup(file, db)
            } catch (failure: Throwable) {
                deleteDatabaseQuietly(file)
                logWarn("Failed to open SQLite snapshot hash index; falling back to bounded in-memory lookup", failure)
                return readBoundedInMemory(input, progress, maxInMemoryRecords)
            }

            return try {
                index.load(input, progress)
                index
            } catch (failure: Throwable) {
                runCatching { index.close() }
                deleteDatabaseQuietly(file)
                logWarn("Failed to load SQLite snapshot hash index; degrading to full SHA-256 recomputation", failure)
                EMPTY_CLOSEABLE
            }
        }

        internal fun readBoundedInMemory(
            input: InputStream,
            progress: (Long) -> Unit,
            maxRecords: Int = DEFAULT_MAX_IN_MEMORY_FALLBACK_RECORDS,
        ): CloseableSnapshotHashLookup {
            val byPath = HashMap<String, SnapshotHashIndex.Record>()
            val byIdentity = HashMap<Pair<Long, Long>, SnapshotHashIndex.Record?>()
            var records = 0L
            var overflowed = false
            return try {
                SnapshotHashIndex.readRecords(input) { record ->
                    records++
                    if (!overflowed) {
                        if (records > maxRecords) {
                            overflowed = true
                            byPath.clear()
                            byIdentity.clear()
                        } else {
                            byPath[record.path] = record
                            val identity = record.dev to record.inode
                            byIdentity[identity] = if (identity in byIdentity) null else record
                        }
                    }
                    if (records % 1000L == 0L) progress(records)
                }
                progress(records)
                if (overflowed) {
                    logWarn("In-memory fallback hash index exceeded cap ($maxRecords records); degrading to full SHA-256 recomputation", null)
                    EMPTY_CLOSEABLE
                } else {
                    BoundedInMemoryLookup(byPath, byIdentity)
                }
            } catch (failure: Throwable) {
                logWarn("Failed to read fallback hash index; degrading to full SHA-256 recomputation", failure)
                EMPTY_CLOSEABLE
            }
        }

        private fun logWarn(message: String, failure: Throwable?) {
            runCatching {
                if (failure != null) Log.w(TAG, message, failure) else Log.w(TAG, message)
            }
        }
    }

    private class BoundedInMemoryLookup(
        private val byPath: Map<String, SnapshotHashIndex.Record>,
        private val byIdentity: Map<Pair<Long, Long>, SnapshotHashIndex.Record?>,
    ) : CloseableSnapshotHashLookup {
        override fun lookup(path: String, size: Long, mtime: Long, dev: Long, inode: Long, nanos: Long): String? {
            if (dev < 0L || inode <= 0L) return null
            val old = byPath[path] ?: byIdentity[dev to inode] ?: return null
            return old.hash.takeIf {
                old.dev == dev && old.inode == inode && old.size == size && old.mtime == mtime &&
                    (old.nanos < 0L || old.nanos == nanos)
            }
        }

        override fun close() = Unit
    }
}
