package com.xayah.core.rootservice.impl

import android.database.sqlite.SQLiteDatabase
import com.xayah.core.util.SnapshotHashIndex
import com.xayah.core.util.SnapshotHashLookup
import java.io.Closeable
import java.io.File
import java.io.InputStream

/** Ephemeral disk index with a fixed 4 MiB SQLite page cache; no per-tree HashMaps. */
internal class DiskSnapshotHashLookup private constructor(private val file: File) : SnapshotHashLookup, Closeable {
    private val database = try { SQLiteDatabase.openOrCreateDatabase(file, null) } catch (failure: Throwable) {
        try { SQLiteDatabase.deleteDatabase(file) } catch (cleanup: Throwable) { failure.addSuppressed(cleanup) }
        throw failure
    }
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
                SQLiteDatabase.deleteDatabase(file)
            }
        }
    }

    companion object {
        private const val PREFIX = "databackup-scan-index-"
        /** Call only while the Root scan lock is held: no active scan index can be removed. */
        fun cleanAbandoned(directory: File) {
            directory.listFiles { _, name -> name.startsWith(PREFIX) }?.forEach { SQLiteDatabase.deleteDatabase(it) }
        }

        fun read(directory: File, input: InputStream, progress: (Long) -> Unit): DiskSnapshotHashLookup {
            val file = File.createTempFile(PREFIX, ".db", directory)
            var index: DiskSnapshotHashLookup? = null
            try {
                index = DiskSnapshotHashLookup(file)
                index.load(input, progress)
                return index
            } catch (failure: Throwable) {
                try { index?.close() } catch (cleanup: Throwable) { failure.addSuppressed(cleanup) }
                try { SQLiteDatabase.deleteDatabase(file) } catch (cleanup: Throwable) { failure.addSuppressed(cleanup) }
                throw failure
            }
        }
    }
}
