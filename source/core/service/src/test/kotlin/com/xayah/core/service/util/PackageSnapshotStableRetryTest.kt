package com.xayah.core.service.util

import com.xayah.core.util.FileSnapshotChainUtil as Chain
import com.xayah.core.util.PathSortedSnapshotEntries
import kotlinx.coroutines.runBlocking
import org.junit.Assert.*
import org.junit.Test
import java.io.IOException
import java.security.MessageDigest

class PackageSnapshotStableRetryTest {
    private fun sha(bytes: ByteArray) = MessageDigest.getInstance("SHA-256").digest(bytes).joinToString("") { "%02x".format(it.toInt() and 255) }
    private fun file(path: String, bytes: ByteArray) = Chain.SnapshotEntry(path, Chain.EntryType.FILE,
        bytes.size.toLong(), mtime = 100, mode = 420, contentSha256 = sha(bytes))

    @Test fun archiveChangeRetriesOnlyAffectedHashesAndReturnsOneMatchingState() = runBlocking {
        val live = linkedMapOf("changed" to "old".toByteArray(), "unchanged" to "keep".toByteArray())
        val initial = live.map { file(it.key, it.value) }
        val rehashed = mutableListOf<Set<String>>()
        val events = mutableListOf<PackageSnapshotStableRetry.RetryEvent>()
        var attempts = 0
        val stable = PackageSnapshotStableRetry.prepare(initial,
            attempt = { entries, round ->
                attempts++
                if (round == 0) live["changed"] = "new".toByteArray() // Same size and mtime: archive hash catches it.
                val archive = live.mapValues { it.value.copyOf() }
                val mismatches = entries.filter { it.contentSha256 != sha(archive.getValue(it.path)) }.mapTo(linkedSetOf()) { it.path }
                PackageSnapshotStableRetry.Attempt(archive, mismatches)
            },
            rescan = { entries, forced ->
                rehashed += forced
                entries.map { if (it.path in forced) file(it.path, live.getValue(it.path)) else it }
            }, onRetry = { events += it })
        assertEquals(2, attempts)
        assertEquals(1, stable.retries)
        assertEquals(setOf("changed"), events.single().changedPaths)
        assertTrue(rehashed.none { "unchanged" in it })
        stable.entries.forEach { assertEquals(it.contentSha256, sha(stable.value.getValue(it.path))) }
        assertEquals("new", String(stable.value.getValue("changed")))
    }

    @Test fun databaseMetadataChangesRehashTheFamilyBeforeTheNextPack() = runBlocking {
        val names = listOf("app.db", "app.db.ini", "app.db-wal", "app.db-shm", "unrelated")
        val live = names.associateWith { "old".toByteArray() }.toMutableMap()
        val initial = names.map { file(it, live.getValue(it)) }
        val forcedRounds = mutableListOf<Set<String>>()
        val stable = PackageSnapshotStableRetry.prepare(initial,
            attempt = { entries, round ->
                if (round == 0) {
                    live["app.db.ini"] = "new".toByteArray()
                    live["app.db-wal"] = "wal".toByteArray()
                }
                val captured = live.mapValues { it.value.copyOf() }
                val changed = entries.filter { it.contentSha256 != sha(captured.getValue(it.path)) }.mapTo(linkedSetOf()) { it.path }
                PackageSnapshotStableRetry.Attempt(captured, changed)
            },
            rescan = { entries, forced ->
                forcedRounds += forced
                entries.map { if (it.path in forced) file(it.path, live.getValue(it.path)) else it }
            })
        assertEquals(1, stable.retries)
        assertTrue(forcedRounds.first().containsAll(names - "unrelated"))
        assertFalse(forcedRounds.any { "unrelated" in it })
        stable.entries.forEach { assertEquals(it.contentSha256, sha(stable.value.getValue(it.path))) }
    }

    @Test fun continuingChangesExhaustThreeRetriesWithoutReturningACommittableValue() = runBlocking {
        val events = mutableListOf<PackageSnapshotStableRetry.RetryEvent>()
        var attempts = 0
        var commitCount = 0
        val failed = runCatching {
            val result = PackageSnapshotStableRetry.prepare(listOf(file("changing", "old".toByteArray())),
                attempt = { _, _ -> attempts++; PackageSnapshotStableRetry.Attempt("never-commit", setOf("changing")) },
                rescan = { entries, _ -> entries }, onRetry = { events += it })
            commitCount++
            result
        }.exceptionOrNull()
        assertTrue(failed is IOException)
        assertTrue(failed!!.message.orEmpty().contains("3 retries (4 attempts)"))
        assertTrue(failed.message.orEmpty().contains("changing"))
        assertEquals(4, attempts)
        assertEquals(0, commitCount)
        assertTrue(events.last().exhausted)
    }

    @Test fun metadataAddsDeletesAndRenamesCauseAReplanBeforeCommit() = runBlocking {
        val initial = listOf(file("old-name", "same".toByteArray()), file("deleted", "drop".toByteArray()))
        val afterTree = listOf(file("new-name", "same".toByteArray()), file("added", "add".toByteArray()))
        var attempts = 0
        val stable = PackageSnapshotStableRetry.prepare(initial,
            attempt = { entries, _ -> attempts++; PackageSnapshotStableRetry.Attempt(entries.map { it.path }) },
            rescan = { _, _ -> afterTree })
        assertEquals(2, attempts)
        assertEquals(afterTree, stable.entries)
        assertEquals(afterTree.map { it.path }, stable.value)
    }

    @Test fun fatalPackingFailureWithNoChangedEntriesDoesNotBecomeAFalseSuccess() = runBlocking {
        var attempts = 0
        val fault = IOException("permission denied while packing")
        val failure = runCatching {
            PackageSnapshotStableRetry.prepare(listOf(file("stable", "old".toByteArray())),
                attempt = { _, _ -> attempts++; PackageSnapshotStableRetry.Attempt<String>(null, packingFailure = fault) },
                rescan = { entries, _ -> entries })
        }.exceptionOrNull()
        assertSame(fault, failure)
        assertEquals(1, attempts)
    }

    @Test fun finalAllowedAttemptCanStillCommitOneConsistentState() = runBlocking {
        val entries = listOf(file("changing", "stable".toByteArray()))
        var attempts = 0
        val events = mutableListOf<PackageSnapshotStableRetry.RetryEvent>()
        val result = PackageSnapshotStableRetry.prepare(entries,
            attempt = { _, round ->
                attempts++
                PackageSnapshotStableRetry.Attempt("final-state", if (round < 3) setOf("changing") else emptySet())
            }, rescan = { current, _ -> current }, onRetry = { events += it })
        assertEquals(4, attempts)
        assertEquals(3, result.retries)
        assertEquals("final-state", result.value)
        assertEquals(3, events.size)
        assertTrue(events.none { it.exhausted })
    }

    @Test fun tarFailureWithADeletedMemberReplansAndKeepsOnlyTheFinalTree() = runBlocking {
        val initial = listOf(file("deleted", "old".toByteArray()), file("kept", "ok".toByteArray()))
        val live = listOf(initial.last())
        var attempts = 0
        val result = PackageSnapshotStableRetry.prepare(initial,
            attempt = { current, round ->
                attempts++
                if (round == 0) PackageSnapshotStableRetry.Attempt<List<String>>(null,
                    packingFailure = IOException("tar could not stat deleted"))
                else PackageSnapshotStableRetry.Attempt(current.map { it.path })
            }, rescan = { _, _ -> live })
        assertEquals(2, attempts)
        assertEquals(1, result.retries)
        assertEquals(live, result.entries)
        assertEquals(listOf("kept"), result.value)
    }

    @Test fun structuralArchiveFailureIsFatalBeforeAnyRescanOrCommit() = runBlocking {
        var rescans = 0
        var commits = 0
        val fault = IOException("unsafe archive member: ../outside")
        val failure = runCatching {
            PackageSnapshotStableRetry.prepare<String>(listOf(file("source", "ok".toByteArray())),
                attempt = { _, _ -> throw fault },
                rescan = { current, _ -> rescans++; current }).also { commits++ }
        }.exceptionOrNull()
        assertSame(fault, failure)
        assertEquals(0, rescans)
        assertEquals(0, commits)
    }

    @Test fun zeroRetriesAllowsOneStableAttemptAndRejectsTheFirstChangedAttempt() = runBlocking {
        val entries = listOf(file("source", "ok".toByteArray()))
        val stable = PackageSnapshotStableRetry.prepare(entries, maxRetries = 0,
            attempt = { _, _ -> PackageSnapshotStableRetry.Attempt("stable") }, rescan = { current, _ -> current })
        assertEquals(0, stable.retries)
        var attempts = 0
        val failure = runCatching {
            PackageSnapshotStableRetry.prepare(entries, maxRetries = 0,
                attempt = { _, _ -> attempts++; PackageSnapshotStableRetry.Attempt("discard", setOf("source")) },
                rescan = { current, _ -> current })
        }.exceptionOrNull()
        assertTrue(failure is IOException)
        assertTrue(failure!!.message.orEmpty().contains("0 retries (1 attempts)"))
        assertEquals(1, attempts)
    }

    @Test fun invalidRetryBoundsFailBeforePacking() = runBlocking {
        for (limit in listOf(-1, 4)) {
            var attempts = 0
            val failure = runCatching {
                PackageSnapshotStableRetry.prepare(emptyList(), maxRetries = limit,
                    attempt = { _, _ -> attempts++; PackageSnapshotStableRetry.Attempt("invalid") },
                    rescan = { current, _ -> current })
            }.exceptionOrNull()
            assertTrue(failure is IllegalArgumentException)
            assertTrue(failure!!.message.orEmpty().contains("actual=$limit"))
            assertEquals(0, attempts)
        }
    }

    @Test fun newlyCreatedWalAndShmForceTheExistingDatabaseFamilyOnly() = runBlocking {
        val database = file("db/app.db", "db".toByteArray())
        val unrelated = file("large-unrelated", "large".toByteArray())
        val initial = listOf(database, unrelated)
        val live = initial + listOf(file("db/app.db-wal", "wal".toByteArray()), file("db/app.db-shm", "shm".toByteArray()))
        val forcedRounds = mutableListOf<Set<String>>()
        val stable = PackageSnapshotStableRetry.prepare(initial,
            attempt = { current, _ -> PackageSnapshotStableRetry.Attempt(current.map { it.path }) },
            rescan = { _, forced -> forcedRounds += forced; live })
        assertEquals(1, stable.retries)
        assertTrue(forcedRounds.any { it.containsAll(setOf("db/app.db", "db/app.db-wal", "db/app.db-shm")) })
        assertTrue(forcedRounds.none { "large-unrelated" in it })
        assertEquals(live.map { it.path }, stable.value)
        assertEquals(live, stable.entries)
    }

    @Test fun sortedLargeTreesCompareSequentiallyWithoutRandomReadsOrRetainedEntries() {
        fun generated(change: Boolean): List<Chain.SnapshotEntry> = object : AbstractList<Chain.SnapshotEntry>(), PathSortedSnapshotEntries {
            override val size = 50000
            override fun get(index: Int): Chain.SnapshotEntry = error("random tree read: index=$index")
            override fun iterator(): Iterator<Chain.SnapshotEntry> = (0 until size).asSequence().map { index ->
                Chain.SnapshotEntry("file-${index.toString().padStart(6, '0')}", Chain.EntryType.FILE,
                    size = if (change && index == 32123) 2 else 1, contentSha256 = "a".repeat(64))
            }.iterator()
        }
        assertTrue(PackageSnapshotStableRetry.changedPaths(generated(false), generated(false)).isEmpty())
        assertEquals(setOf("file-032123"), PackageSnapshotStableRetry.changedPaths(generated(false), generated(true)))
        val before = listOf(file("c", "old".toByteArray()), file("a", "same".toByteArray()), file("deleted", "gone".toByteArray()))
        val after = listOf(file("added", "new".toByteArray()), before[1], file("c", "new".toByteArray()))
        assertEquals(setOf("added", "c", "deleted"), PackageSnapshotStableRetry.changedPaths(before, after))
    }
}
