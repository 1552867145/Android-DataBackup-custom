package com.xayah.core.rootservice.service

import android.database.sqlite.SQLiteDatabase
import com.xayah.core.util.SnapshotScanDiskList
import java.io.DataOutputStream
import java.io.File

/** Only path/offset/length live in SQLite; no complete scan list or in-memory sorting. */
internal class SnapshotScanSqliteIndex(directory: File) : SnapshotScanDiskList.IndexBuilder {
    private val file = File.createTempFile("snapshot-scan-sort-", ".db", directory)
    private val database = try { SQLiteDatabase.openOrCreateDatabase(file, null) } catch (failure: Throwable) {
        try { SQLiteDatabase.deleteDatabase(file) } catch (cleanup: Throwable) { failure.addSuppressed(cleanup) }
        throw failure
    }
    private var insert: android.database.sqlite.SQLiteStatement? = null
    private var transaction = false
    private var closed = false

    init {
        try {
            // journal_mode returns a row, even for assignment; Android execSQL rejects it.
            database.rawQuery("PRAGMA journal_mode=OFF", null).use { cursor ->
                check(cursor.moveToFirst() && cursor.getString(0).equals("off", ignoreCase = true)) {
                    "Snapshot scan sort SQLite journal_mode=OFF was not applied"
                }
            }
            database.execSQL("PRAGMA synchronous=OFF")
            database.execSQL("PRAGMA cache_size=-4096")
            database.execSQL("PRAGMA temp_store=FILE")
            database.execSQL("CREATE TABLE records (sort_key BLOB PRIMARY KEY, file_offset INTEGER NOT NULL, record_length INTEGER NOT NULL) WITHOUT ROWID")
            insert = database.compileStatement("INSERT INTO records VALUES (?, ?, ?)")
            database.beginTransaction()
            transaction = true
        } catch (failure: Throwable) {
            try { close() } catch (cleanup: Throwable) { failure.addSuppressed(cleanup) }
            throw failure
        }
    }

    override fun add(path: String, offset: Long, length: Long) {
        require(transaction && offset >= 8 && length > 0) { "Invalid snapshot scan index record: path=$path offset=$offset length=$length" }
        // Byte ordering of UTF-16BE code units matches Kotlin/Java String.compareTo,
        // including supplementary characters, unlike SQLite's default UTF-8 order.
        requireNotNull(insert).apply {
            clearBindings()
            bindBlob(1, path.toByteArray(Charsets.UTF_16BE))
            bindLong(2, offset)
            bindLong(3, length)
            executeInsert()
        }
    }

    override fun writeSorted(indexFile: File): Long {
        database.setTransactionSuccessful()
        database.endTransaction()
        transaction = false
        var count = 0L
        DataOutputStream(indexFile.outputStream().buffered()).use { output ->
            database.rawQuery("SELECT file_offset, record_length FROM records ORDER BY sort_key", null).use { rows ->
                while (rows.moveToNext()) {
                    output.writeLong(rows.getLong(0))
                    output.writeLong(rows.getLong(1))
                    count++
                }
            }
        }
        return count
    }

    override fun close() {
        if (closed) return
        closed = true
        try {
            try { insert?.close() } finally { if (transaction) database.endTransaction() }
        } finally {
            try { database.close() } finally {
                file.delete()
                File(file.path + "-journal").delete()
                File(file.path + "-wal").delete()
                File(file.path + "-shm").delete()
            }
        }
    }
}
