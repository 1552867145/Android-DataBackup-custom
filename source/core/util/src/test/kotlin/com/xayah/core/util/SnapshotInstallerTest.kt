package com.xayah.core.util

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File
import java.nio.file.Files
import java.nio.file.LinkOption

class SnapshotInstallerTest {
    @get:Rule val temp = TemporaryFolder()

    private fun setupStageAndTarget(parentName: String? = null): Triple<File, File, File> {
        val parent = if (parentName != null) temp.newFolder(parentName) else temp.newFolder()
        val target = File(parent, "com.example.app").apply { mkdirs() }
        val stage = File(parent, ".databackup-test").apply { mkdirs() }
        val tree = File(stage, "new").apply { mkdirs() }
        val old = File(stage, "old").apply { mkdirs() }
        return Triple(target, tree, old)
    }

    @Test
    fun publishAndCommitWritesCompleteJournal() {
        val (target, tree, old) = setupStageAndTarget()
        File(target, "a.txt").writeText("old-a")
        File(tree, "a.txt").writeText("new-a")
        File(tree, "b.txt").writeText("new-b")
        val journalFile = File(old.parentFile!!, SnapshotInstaller.JOURNAL_FILE_NAME)

        val pending = SnapshotInstaller.publish(
            tree = tree,
            target = target,
            old = old,
            clean = true,
            protectedNames = emptySet(),
            isDirectory = { it.isDirectory },
            journalFile = journalFile,
        )
        assertEquals("new-a", File(target, "a.txt").readText())
        assertEquals("new-b", File(target, "b.txt").readText())
        assertEquals(SnapshotInstaller.JournalState.PUBLISHED, SnapshotInstaller.readJournal(journalFile).state)

        pending.markCommitted()
        assertEquals(SnapshotInstaller.JournalState.COMMITTED, SnapshotInstaller.readJournal(journalFile).state)
        assertFalse(SnapshotInstaller.rollbackFromJournal(journalFile))
    }

    @Test
    fun crashAfterPublishRollsBackCleanlyFromDiskJournal() {
        val (target, tree, old) = setupStageAndTarget()
        File(target, "a.txt").writeText("old-a")
        File(target, "only-old.txt").writeText("keep-me")
        File(tree, "a.txt").writeText("new-a")
        File(tree, "only-new.txt").writeText("drop-me")
        val journalFile = File(old.parentFile!!, SnapshotInstaller.JOURNAL_FILE_NAME)
        val savedDirMeta = listOf(
            SnapshotInstaller.DirectoryMetadata(target.path, 0L, 1700000000L, 0x1c0, 1000, 1000)
        )

        // Publish succeeds, then process dies before finishSnapshotInstall (pending object lost).
        SnapshotInstaller.publish(
            tree = tree,
            target = target,
            old = old,
            clean = true,
            protectedNames = emptySet(),
            isDirectory = { it.isDirectory },
            journalFile = journalFile,
            previousDirectories = savedDirMeta,
        )
        assertEquals("new-a", File(target, "a.txt").readText())
        assertFalse(File(target, "only-old.txt").exists())

        val restoredDirs = mutableListOf<SnapshotInstaller.DirectoryMetadata>()
        val rolledBack = SnapshotInstaller.rollbackFromJournal(
            journalFile = journalFile,
            restoreDirectories = { restoredDirs.addAll(it) },
        )
        assertTrue(rolledBack)
        assertEquals("old-a", File(target, "a.txt").readText())
        assertEquals("keep-me", File(target, "only-old.txt").readText())
        assertFalse(File(target, "only-new.txt").exists())
        assertEquals(savedDirMeta, restoredDirs)
        assertEquals(SnapshotInstaller.JournalState.ROLLED_BACK, SnapshotInstaller.readJournal(journalFile).state)

        // Second rollback call is a safe no-op.
        assertFalse(SnapshotInstaller.rollbackFromJournal(journalFile))
    }

    @Test
    fun crashMidPublishWithUnexecutedWalMoveAndTruncatedTailRollsBackIdempotently() {
        val (target, tree, old) = setupStageAndTarget()
        val oldA = File(target, "a.txt").apply { writeText("old-a") }
        val newA = File(tree, "a.txt").apply { writeText("new-a") }
        val newB = File(tree, "b.txt").apply { writeText("new-b") }
        val journalFile = File(old.parentFile!!, SnapshotInstaller.JOURNAL_FILE_NAME)

        // Simulate a crash mid-publish:
        // 1. HEADER written
        // 2. MOVE oldA -> old/0 executed
        // 3. MOVE newA -> target/a.txt written to WAL, but process crashed BEFORE rename executed!
        // 4. Truncated tail line appended
        SnapshotInstaller.JournalWriter(journalFile).use { w ->
            w.writeHeader(old.parentFile!!, target, old, tree, clean = true)
            val movedOldA = File(old, "0")
            w.writeMove(oldA, movedOldA)
            assertTrue(oldA.renameTo(movedOldA))
            // WAL recorded before rename, then crash before rename:
            w.writeMove(newA, File(target, "a.txt"))
        }
        journalFile.appendText("{\"type\":\"MOVE\",\"from\":\"${newB.path}\"") // truncated JSON

        val data = SnapshotInstaller.readJournal(journalFile)
        assertEquals(SnapshotInstaller.JournalState.PUBLISHING, data.state)
        assertEquals(2L, data.moveCount)

        assertTrue(SnapshotInstaller.rollbackFromJournal(journalFile))
        assertEquals("old-a", File(target, "a.txt").readText())
        assertTrue(newA.exists())
        assertTrue(newB.exists())
        assertEquals(SnapshotInstaller.JournalState.ROLLED_BACK, SnapshotInstaller.readJournal(journalFile).state)
    }

    @Test
    fun danglingSymlinkRollsBackProperly() {
        val (target, tree, old) = setupStageAndTarget()
        val targetLink = File(target, "dangling")
        Files.createSymbolicLink(targetLink.toPath(), File("/nonexistent/target").toPath())
        File(tree, "dangling").writeText("regular-replacement")
        val journalFile = File(old.parentFile!!, SnapshotInstaller.JOURNAL_FILE_NAME)

        SnapshotInstaller.publish(
            tree = tree,
            target = target,
            old = old,
            clean = true,
            protectedNames = emptySet(),
            isDirectory = { Files.isDirectory(it.toPath(), LinkOption.NOFOLLOW_LINKS) },
            journalFile = journalFile,
        )
        assertTrue(Files.isRegularFile(targetLink.toPath(), LinkOption.NOFOLLOW_LINKS))

        assertTrue(SnapshotInstaller.rollbackFromJournal(journalFile))
        assertTrue(Files.isSymbolicLink(targetLink.toPath()))
        assertEquals("/nonexistent/target", Files.readSymbolicLink(targetLink.toPath()).toString())
    }

    @Test
    fun reverseLineStreamingHandlesEdgeCasesAcrossTinyChunkSizes() {
        val chunkSizes = listOf(1, 3, 7, 16, 32, 64)

        // Empty file
        val emptyFile = temp.newFile("empty.jsonl")
        for (chunkSize in chunkSizes) {
            val emitted = mutableListOf<Pair<String, Boolean>>()
            SnapshotInstaller.forEachLineReversed(emptyFile, chunkSize = chunkSize) { line, isLast ->
                emitted.add(line to isLast)
            }
            assertTrue("Expected empty result for chunkSize=$chunkSize", emitted.isEmpty())
        }

        // Single line without trailing newline
        val singleNoNl = temp.newFile("single-no-nl.jsonl").apply {
            writeText("单行🚀payload", Charsets.UTF_8)
        }
        for (chunkSize in chunkSizes) {
            val emitted = mutableListOf<Pair<String, Boolean>>()
            SnapshotInstaller.forEachLineReversed(singleNoNl, chunkSize = chunkSize) { line, isLast ->
                emitted.add(line to isLast)
            }
            assertEquals(listOf("单行🚀payload" to true), emitted)
        }

        // Single LF and single CRLF
        val singleLf = temp.newFile("single-lf.jsonl").apply { writeBytes(byteArrayOf('\n'.code.toByte())) }
        val singleCrlf = temp.newFile("single-crlf.jsonl").apply { writeBytes(byteArrayOf('\r'.code.toByte(), '\n'.code.toByte())) }
        for (chunkSize in chunkSizes) {
            val lfEmitted = mutableListOf<Pair<String, Boolean>>()
            SnapshotInstaller.forEachLineReversed(singleLf, chunkSize = chunkSize) { line, isLast ->
                lfEmitted.add(line to isLast)
            }
            assertEquals(listOf("" to true), lfEmitted)

            val crlfEmitted = mutableListOf<Pair<String, Boolean>>()
            SnapshotInstaller.forEachLineReversed(singleCrlf, chunkSize = chunkSize) { line, isLast ->
                crlfEmitted.add(line to isLast)
            }
            assertEquals(listOf("" to true), crlfEmitted)
        }

        // Complex mix: multi-byte UTF-8 (Chinese + 4-byte emoji), long line > chunkSize,
        // mixed CRLF & LF, blank lines, and missing trailing newline.
        val expectedForward = listOf(
            "first/中文路径/文件.txt",
            "",
            "emoji/🚀🔥🎉/数据_" + "长".repeat(120),
            "ascii-crlf-line",
            "truncated-tail-without-newline-测试🧪",
        )
        val rawContent = buildString {
            append(expectedForward[0]).append("\r\n")
            append(expectedForward[1]).append("\n")
            append(expectedForward[2]).append("\r\n")
            append(expectedForward[3]).append("\n")
            append(expectedForward[4])
        }
        val mixedFile = temp.newFile("mixed.jsonl").apply {
            writeBytes(rawContent.toByteArray(Charsets.UTF_8))
        }
        val expectedReversed = expectedForward.reversed().mapIndexed { idx, line -> line to (idx == 0) }
        for (chunkSize in chunkSizes) {
            val emitted = mutableListOf<Pair<String, Boolean>>()
            SnapshotInstaller.forEachLineReversed(mixedFile, chunkSize = chunkSize) { line, isLast ->
                emitted.add(line to isLast)
            }
            assertEquals("Mismatch for chunkSize=$chunkSize", expectedReversed, emitted)
        }

        // Trailing blank line (\n\n) must preserve the trailing empty line as isLastLineInFile=true
        val trailingBlank = temp.newFile("trailing-blank.jsonl").apply {
            writeBytes("alpha\r\nbeta\n\n".toByteArray(Charsets.UTF_8))
        }
        for (chunkSize in chunkSizes) {
            val emitted = mutableListOf<Pair<String, Boolean>>()
            SnapshotInstaller.forEachLineReversed(trailingBlank, chunkSize = chunkSize) { line, isLast ->
                emitted.add(line to isLast)
            }
            assertEquals(
                listOf("" to true, "beta" to false, "alpha" to false),
                emitted,
            )
        }
    }

    @Test
    fun rollbackWithTinyChunksHandlesUtf8LongPathsCrlfAndTruncatedUtf8Tail() {
        val (target, tree, old) = setupStageAndTarget()
        val longName = "数据_" + "a".repeat(90) + "_🚀.txt"
        val origUtf8 = File(target, "中文文件_🎉.txt").apply { writeText("old-utf8") }
        val origLong = File(target, longName).apply { writeText("old-long") }
        val newUtf8 = File(tree, "中文文件_🎉.txt").apply { writeText("new-utf8") }
        val newLong = File(tree, longName).apply { writeText("new-long") }
        val unexecuted = File(tree, "未执行_🧪.txt").apply { writeText("never-moved") }
        val journalFile = File(old.parentFile!!, SnapshotInstaller.JOURNAL_FILE_NAME)

        val savedDirs = (0 until 5).map { idx ->
            SnapshotInstaller.DirectoryMetadata(
                path = File(target, "目录_$idx").path,
                size = 4096L,
                mtime = 1700000000L + idx,
                mode = 0x1c0,
                uid = 1000,
                gid = 1000,
            )
        }

        // Simulate moves on disk and write WAL with CRLF line endings + truncated mid-UTF-8 tail.
        val old0 = File(old, "0")
        val old1 = File(old, "1")
        assertTrue(origUtf8.renameTo(old0))
        assertTrue(newUtf8.renameTo(origUtf8))
        assertTrue(origLong.renameTo(old1))
        assertTrue(newLong.renameTo(origLong))

        val gson = com.google.gson.Gson()
        val lines = mutableListOf<String>()
        lines.add(
            gson.toJson(
                mapOf(
                    "type" to "HEADER",
                    "version" to 1,
                    "stage" to old.parentFile!!.path,
                    "target" to target.path,
                    "old" to old.path,
                    "tree" to tree.path,
                    "clean" to false,
                )
            )
        )
        savedDirs.forEach { d ->
            lines.add(
                gson.toJson(
                    mapOf(
                        "type" to "DIR_META",
                        "path" to d.path,
                        "size" to d.size,
                        "mtime" to d.mtime,
                        "mode" to d.mode,
                        "uid" to d.uid,
                        "gid" to d.gid,
                    )
                )
            )
        }
        lines.add(gson.toJson(mapOf("type" to "MOVE", "from" to origUtf8.path, "to" to old0.path)))
        lines.add(gson.toJson(mapOf("type" to "MOVE", "from" to newUtf8.path, "to" to origUtf8.path)))
        lines.add(gson.toJson(mapOf("type" to "MOVE", "from" to origLong.path, "to" to old1.path)))
        lines.add(gson.toJson(mapOf("type" to "MOVE", "from" to newLong.path, "to" to origLong.path)))
        // Executed WAL record before rename crashed:
        lines.add(gson.toJson(mapOf("type" to "MOVE", "from" to unexecuted.path, "to" to File(target, unexecuted.name).path)))

        val crlfPayload = lines.joinToString("\r\n", postfix = "\r\n").toByteArray(Charsets.UTF_8)
        // Append truncated JSON ending halfway through a 3-byte UTF-8 character ('中' = E4 B8 AD -> write E4 B8).
        val truncatedTail = "{\"type\":\"MOVE\",\"from\":\"/tmp/".toByteArray(Charsets.UTF_8) +
            byteArrayOf(0xE4.toByte(), 0xB8.toByte())
        journalFile.writeBytes(crlfPayload + truncatedTail)

        val summary = SnapshotInstaller.readJournalSummary(journalFile)
        assertEquals(SnapshotInstaller.JournalState.PUBLISHING, summary.state)
        assertEquals(5L, summary.moveCount)
        assertEquals(5L, summary.directoryCount)

        val observedBatchSizes = mutableListOf<Int>()
        val restoredDirs = mutableListOf<SnapshotInstaller.DirectoryMetadata>()
        val rolledBack = SnapshotInstaller.rollbackFromJournalInternal(
            journalFile = journalFile,
            reverseChunkSize = 16,
            directoryBatchSize = 2,
            restoreDirectories = { batch ->
                observedBatchSizes.add(batch.size)
                restoredDirs.addAll(batch)
            },
        )
        assertTrue(rolledBack)
        assertEquals("old-utf8", origUtf8.readText())
        assertEquals("old-long", origLong.readText())
        assertEquals("new-utf8", newUtf8.readText())
        assertEquals("new-long", newLong.readText())
        assertTrue(unexecuted.exists())
        assertEquals(listOf(2, 2, 1), observedBatchSizes)
        assertEquals(savedDirs, restoredDirs)
        assertEquals(SnapshotInstaller.JournalState.ROLLED_BACK, SnapshotInstaller.readJournalSummary(journalFile).state)
    }

    @Test
    fun readJournalHeaderStopsEarlyAndCorruptNonTailLinesAreRejected() {
        val (target, tree, old) = setupStageAndTarget()
        val journalFile = File(old.parentFile!!, SnapshotInstaller.JOURNAL_FILE_NAME)

        // Valid HEADER followed by corrupt non-tail line and a valid tail line.
        SnapshotInstaller.JournalWriter(journalFile).use { w ->
            w.writeHeader(old.parentFile!!, target, old, tree, clean = true)
        }
        journalFile.appendText("{not-valid-json\n{\"type\":\"PUBLISHED\"}\n")

        // Header-only read succeeds without scanning past HEADER.
        val header = SnapshotInstaller.readJournalHeader(journalFile)
        assertEquals(target.path, header.target)
        assertEquals(old.path, header.old)

        // Full summary scan rejects the corrupt non-tail line.
        val summaryError = runCatching { SnapshotInstaller.readJournalSummary(journalFile) }.exceptionOrNull()
        assertTrue(summaryError is IllegalStateException)

        // Unsupported version always throws IllegalArgumentException even as the only line.
        val badVersion = temp.newFile("bad-version.jsonl").apply {
            writeText("{\"type\":\"HEADER\",\"version\":99,\"stage\":\"s\",\"target\":\"t\",\"old\":\"o\",\"tree\":\"r\",\"clean\":true}\n")
        }
        assertTrue(runCatching { SnapshotInstaller.readJournalHeader(badVersion) }.exceptionOrNull() is IllegalArgumentException)
        assertTrue(runCatching { SnapshotInstaller.readJournalSummary(badVersion) }.exceptionOrNull() is IllegalArgumentException)

        // Empty WAL throws IllegalArgumentException (missing HEADER).
        val emptyWal = temp.newFile("empty-wal.jsonl")
        assertTrue(runCatching { SnapshotInstaller.readJournalHeader(emptyWal) }.exceptionOrNull() is IllegalArgumentException)
        assertTrue(runCatching { SnapshotInstaller.readJournalSummary(emptyWal) }.exceptionOrNull() is IllegalArgumentException)
    }

    @Test
    fun publishFailureWithJournalRollsBackInReverseOrder() {
        val (target, tree, old) = setupStageAndTarget()
        File(target, "a.txt").writeText("old-a")
        File(target, "b.txt").writeText("old-b")
        File(tree, "a.txt").writeText("new-a")
        File(tree, "b.txt").writeText("new-b")
        File(tree, "c.txt").writeText("new-c")
        val journalFile = File(old.parentFile!!, SnapshotInstaller.JOURNAL_FILE_NAME)

        var renameCalls = 0
        val failure = runCatching {
            SnapshotInstaller.publish(
                tree = tree,
                target = target,
                old = old,
                clean = true,
                protectedNames = emptySet(),
                isDirectory = { it.isDirectory },
                journalFile = journalFile,
                rename = { from, to ->
                    renameCalls++
                    if (renameCalls == 4) error("injected failure on 4th rename")
                    check(from.renameTo(to)) { "Rename failed: $from -> $to" }
                },
            )
        }.exceptionOrNull()
        assertTrue(failure is IllegalStateException)
        assertEquals("old-a", File(target, "a.txt").readText())
        assertEquals("old-b", File(target, "b.txt").readText())
        assertFalse(File(target, "c.txt").exists())
        assertEquals("new-a", File(tree, "a.txt").readText())
        assertEquals("new-b", File(tree, "b.txt").readText())
        assertEquals("new-c", File(tree, "c.txt").readText())
        assertEquals(SnapshotInstaller.JournalState.ROLLED_BACK, SnapshotInstaller.readJournalSummary(journalFile).state)
    }

    @Test
    fun largeScaleWalStreamingRollbackAndCommitSucceedInExactOrderWithBoundedBatches() {
        val (target, tree, old) = setupStageAndTarget()
        val moveCount = 100_000
        val dirCount = 500
        val journalFile = File(old.parentFile!!, SnapshotInstaller.JOURNAL_FILE_NAME)

        // Write a large 100,000-move + 500-dir WAL (~16 MB) in streaming fashion.
        journalFile.bufferedWriter(Charsets.UTF_8, 64 * 1024).use { writer ->
            writer.write(
                """{"type":"HEADER","version":1,"stage":"${old.parentFile!!.path}","target":"${target.path}","old":"${old.path}","tree":"${tree.path}","clean":false}"""
            )
            writer.newLine()
            for (d in 0 until dirCount) {
                writer.write(
                    """{"type":"DIR_META","path":"${target.path}/dir_$d","size":4096,"mtime":${1700000000L + d},"mode":448,"uid":1000,"gid":1000}"""
                )
                writer.newLine()
            }
            for (i in 0 until moveCount) {
                writer.write(
                    """{"type":"MOVE","from":"${target.path}/f_$i","to":"${old.path}/$i"}"""
                )
                writer.newLine()
            }
            writer.write("""{"type":"PUBLISHED"}""")
            writer.newLine()
        }

        val summary = SnapshotInstaller.readJournalSummary(journalFile)
        assertEquals(SnapshotInstaller.JournalState.PUBLISHED, summary.state)
        assertEquals(moveCount.toLong(), summary.moveCount)
        assertEquals(dirCount.toLong(), summary.directoryCount)

        // Roll back using virtual filesystem predicates that assert exact reverse order
        // without allocating a 100k-element list in memory.
        var expectedNextMoveIndex = moveCount - 1
        var undoneMoves = 0
        var expectedNextDirIndex = 0
        var maxObservedDirBatch = 0

        val rolledBack = SnapshotInstaller.rollbackFromJournalInternal(
            journalFile = journalFile,
            summary = summary,
            exists = { file -> file.parentFile?.path == old.path },
            rename = { toFile, fromFile ->
                assertEquals("${old.path}/$expectedNextMoveIndex", toFile.path)
                assertEquals("${target.path}/f_$expectedNextMoveIndex", fromFile.path)
                expectedNextMoveIndex--
                undoneMoves++
            },
            restoreDirectories = { batch ->
                assertTrue("Directory batch must be bounded by 128, actual=${batch.size}", batch.size <= 128)
                if (batch.size > maxObservedDirBatch) maxObservedDirBatch = batch.size
                for (dir in batch) {
                    assertEquals("${target.path}/dir_$expectedNextDirIndex", dir.path)
                    expectedNextDirIndex++
                }
            },
            reverseChunkSize = 4096,
            directoryBatchSize = 128,
        )

        assertTrue(rolledBack)
        assertEquals(moveCount, undoneMoves)
        assertEquals(-1, expectedNextMoveIndex)
        assertEquals(dirCount, expectedNextDirIndex)
        assertEquals(128, maxObservedDirBatch)
        assertEquals(SnapshotInstaller.JournalState.ROLLED_BACK, SnapshotInstaller.readJournalSummary(journalFile).state)
        assertFalse(SnapshotInstaller.rollbackFromJournal(journalFile))

        // Also verify large-scale commit path stays streaming and transitions PUBLISHED -> COMMITTED.
        val commitWal = temp.newFile("large-commit.jsonl")
        val commitMoveCount = 50_000
        commitWal.bufferedWriter(Charsets.UTF_8, 64 * 1024).use { writer ->
            writer.write(
                """{"type":"HEADER","version":1,"stage":"${old.parentFile!!.path}","target":"${target.path}","old":"${old.path}","tree":"${tree.path}","clean":true}"""
            )
            writer.newLine()
            for (i in 0 until commitMoveCount) {
                writer.write("""{"type":"MOVE","from":"${tree.path}/g_$i","to":"${target.path}/g_$i"}""")
                writer.newLine()
            }
            writer.write("""{"type":"PUBLISHED"}""")
            writer.newLine()
        }
        val commitSummary = SnapshotInstaller.readJournalSummary(commitWal)
        assertEquals(SnapshotInstaller.JournalState.PUBLISHED, commitSummary.state)
        assertEquals(commitMoveCount.toLong(), commitSummary.moveCount)
        SnapshotInstaller.appendJournalState(commitWal, SnapshotInstaller.JournalState.COMMITTED)
        assertEquals(SnapshotInstaller.JournalState.COMMITTED, SnapshotInstaller.readJournalSummary(commitWal).state)
        assertFalse(SnapshotInstaller.rollbackFromJournal(commitWal))
    }

    @Test
    fun reverseLineStreamingHandlesLineExceedingDefaultChunkSize() {
        val hugeLine = "长路径_" + "中🚀".repeat(12_000) + "_end" // > 84 KB UTF-8 (> 64 KB default chunk)
        assertTrue(hugeLine.toByteArray(Charsets.UTF_8).size > SnapshotInstaller.DEFAULT_REVERSE_READ_CHUNK_SIZE)
        val expectedForward = listOf(
            "prefix-line",
            hugeLine,
            "suffix-line-🎉",
        )
        val file = temp.newFile("huge-line.jsonl").apply {
            writeBytes("${expectedForward[0]}\r\n${expectedForward[1]}\r\n${expectedForward[2]}\n".toByteArray(Charsets.UTF_8))
        }

        val emitted = mutableListOf<Pair<String, Boolean>>()
        SnapshotInstaller.forEachLineReversed(file) { line, isLast ->
            emitted.add(line to isLast)
        }
        assertEquals(
            expectedForward.reversed().mapIndexed { idx, line -> line to (idx == 0) },
            emitted,
        )
    }

    @Test
    fun pendingRollbackWithJournalStreamsAndIsIdempotent() {
        val (target, tree, old) = setupStageAndTarget()
        File(target, "a.txt").writeText("old-a")
        File(target, "only-old.txt").writeText("keep-me")
        File(tree, "a.txt").writeText("new-a")
        File(tree, "only-new.txt").writeText("drop-me")
        val journalFile = File(old.parentFile!!, SnapshotInstaller.JOURNAL_FILE_NAME)

        val pending = SnapshotInstaller.publish(
            tree = tree,
            target = target,
            old = old,
            clean = true,
            protectedNames = emptySet(),
            isDirectory = { it.isDirectory },
            journalFile = journalFile,
        )
        assertEquals("new-a", File(target, "a.txt").readText())
        assertTrue(File(target, "only-new.txt").exists())

        // Roll back via Pending (which streams from journalFile instead of an in-memory undo list).
        pending.rollback()
        assertEquals("old-a", File(target, "a.txt").readText())
        assertEquals("keep-me", File(target, "only-old.txt").readText())
        assertFalse(File(target, "only-new.txt").exists())
        assertEquals("new-a", File(tree, "a.txt").readText())
        assertEquals("drop-me", File(tree, "only-new.txt").readText())

        // Calling rollback a second time is an idempotent no-op.
        pending.rollback()
        pending.markRolledBack()
        assertEquals(SnapshotInstaller.JournalState.ROLLED_BACK, SnapshotInstaller.readJournalSummary(journalFile).state)
    }

    @Test
    fun reverseLineStreamingHandlesExactChunkSizeMultiplesAndSplitCrlf() {
        val chunkSize = SnapshotInstaller.DEFAULT_REVERSE_READ_CHUNK_SIZE
        val halfMinusOne = "a".repeat(chunkSize / 2 - 1)
        val halfExact = "b".repeat(chunkSize / 2)

        // Exact chunkSize (65536 bytes) with trailing LF
        val exactWithNl = temp.newFile("exact-with-nl.jsonl").apply {
            val second = "c".repeat(chunkSize / 2 - 1)
            writeBytes("$halfMinusOne\n$second\n".toByteArray(Charsets.UTF_8))
        }
        assertEquals(chunkSize.toLong(), exactWithNl.length())
        val exactWithNlEmitted = mutableListOf<Pair<String, Boolean>>()
        SnapshotInstaller.forEachLineReversed(exactWithNl) { line, isLast ->
            exactWithNlEmitted.add(line to isLast)
        }
        assertEquals(listOf("c".repeat(chunkSize / 2 - 1) to true, halfMinusOne to false), exactWithNlEmitted)

        // Exact chunkSize (65536 bytes) without trailing LF
        val exactNoNl = temp.newFile("exact-no-nl.jsonl").apply {
            writeBytes("$halfMinusOne\n$halfExact".toByteArray(Charsets.UTF_8))
        }
        assertEquals(chunkSize.toLong(), exactNoNl.length())
        val exactNoNlEmitted = mutableListOf<Pair<String, Boolean>>()
        SnapshotInstaller.forEachLineReversed(exactNoNl) { line, isLast ->
            exactNoNlEmitted.add(line to isLast)
        }
        assertEquals(listOf(halfExact to true, halfMinusOne to false), exactNoNlEmitted)

        // chunkSize + 1 (65537 bytes) with trailing LF so position == chunkSize exactly
        val plusOneWithNl = temp.newFile("plus-one-with-nl.jsonl").apply {
            writeBytes("$halfMinusOne\n$halfExact\n".toByteArray(Charsets.UTF_8))
        }
        assertEquals(chunkSize.toLong() + 1L, plusOneWithNl.length())
        val plusOneEmitted = mutableListOf<Pair<String, Boolean>>()
        SnapshotInstaller.forEachLineReversed(plusOneWithNl) { line, isLast ->
            plusOneEmitted.add(line to isLast)
        }
        assertEquals(listOf(halfExact to true, halfMinusOne to false), plusOneEmitted)

        // 2 * chunkSize + 1 (131073 bytes) with trailing LF so position == 2 * chunkSize
        val fourLines = listOf(
            "1".repeat(chunkSize / 2 - 1),
            "2".repeat(chunkSize / 2 - 1),
            "3".repeat(chunkSize / 2 - 1),
            "4".repeat(chunkSize / 2),
        )
        val doublePlusOne = temp.newFile("double-plus-one.jsonl").apply {
            writeBytes(fourLines.joinToString("\n", postfix = "\n").toByteArray(Charsets.UTF_8))
        }
        assertEquals(chunkSize.toLong() * 2L + 1L, doublePlusOne.length())
        val doubleEmitted = mutableListOf<Pair<String, Boolean>>()
        SnapshotInstaller.forEachLineReversed(doublePlusOne) { line, isLast ->
            doubleEmitted.add(line to isLast)
        }
        assertEquals(
            fourLines.reversed().mapIndexed { idx, line -> line to (idx == 0) },
            doubleEmitted,
        )

        // Explicit CRLF split right across chunk boundary (\r at end of chunk N-1, \n at start of chunk N)
        val splitCrlf1 = temp.newFile("split-crlf-1.jsonl").apply {
            writeBytes("aaaa\r\nbbbb\n".toByteArray(Charsets.UTF_8))
        }
        val splitEmitted1 = mutableListOf<Pair<String, Boolean>>()
        SnapshotInstaller.forEachLineReversed(splitCrlf1, chunkSize = 5) { line, isLast ->
            splitEmitted1.add(line to isLast)
        }
        assertEquals(listOf("bbbb" to true, "aaaa" to false), splitEmitted1)

        val splitCrlf2 = temp.newFile("split-crlf-2.jsonl").apply {
            writeBytes("a\nb\r\nc\n".toByteArray(Charsets.UTF_8))
        }
        val splitEmitted2 = mutableListOf<Pair<String, Boolean>>()
        SnapshotInstaller.forEachLineReversed(splitCrlf2, chunkSize = 3) { line, isLast ->
            splitEmitted2.add(line to isLast)
        }
        assertEquals(listOf("c" to true, "b" to false, "a" to false), splitEmitted2)

        val splitCrlf3 = temp.newFile("split-crlf-3.jsonl").apply {
            writeBytes("aaaa\r\nbbbb\r\n".toByteArray(Charsets.UTF_8))
        }
        for (cs in listOf(5, 6)) {
            val splitEmitted3 = mutableListOf<Pair<String, Boolean>>()
            SnapshotInstaller.forEachLineReversed(splitCrlf3, chunkSize = cs) { line, isLast ->
                splitEmitted3.add(line to isLast)
            }
            assertEquals("Mismatch for chunkSize=$cs", listOf("bbbb" to true, "aaaa" to false), splitEmitted3)
        }
    }

    @Test
    fun crashMidRollbackFollowedByRetryCompletesIdempotentlyAndMissingJournalFailsLoudly() {
        // 1. Crash mid-rollback via rollbackFromJournal followed by retry
        val (target1, tree1, old1) = setupStageAndTarget()
        File(target1, "a.txt").writeText("old-a")
        File(target1, "b.txt").writeText("old-b")
        File(tree1, "a.txt").writeText("new-a")
        File(tree1, "b.txt").writeText("new-b")
        File(tree1, "c.txt").writeText("new-c")
        val journal1 = File(old1.parentFile!!, SnapshotInstaller.JOURNAL_FILE_NAME)

        SnapshotInstaller.publish(
            tree = tree1,
            target = target1,
            old = old1,
            clean = true,
            protectedNames = emptySet(),
            isDirectory = { it.isDirectory },
            journalFile = journal1,
        )

        var rollbackRenames = 0
        val midRollbackFailure = runCatching {
            SnapshotInstaller.rollbackFromJournal(
                journalFile = journal1,
                rename = { from, to ->
                    rollbackRenames++
                    if (rollbackRenames == 3) error("simulated crash mid-rollback")
                    check(from.renameTo(to)) { "Rename failed: $from -> $to" }
                },
            )
        }.exceptionOrNull()
        assertTrue(midRollbackFailure is IllegalStateException)
        assertEquals(SnapshotInstaller.JournalState.PUBLISHED, SnapshotInstaller.readJournalSummary(journal1).state)

        // Retry rollback completes idempotently and marks ROLLED_BACK
        assertTrue(SnapshotInstaller.rollbackFromJournal(journal1))
        assertEquals("old-a", File(target1, "a.txt").readText())
        assertEquals("old-b", File(target1, "b.txt").readText())
        assertFalse(File(target1, "c.txt").exists())
        assertEquals("new-a", File(tree1, "a.txt").readText())
        assertEquals("new-b", File(tree1, "b.txt").readText())
        assertEquals("new-c", File(tree1, "c.txt").readText())
        assertEquals(SnapshotInstaller.JournalState.ROLLED_BACK, SnapshotInstaller.readJournalSummary(journal1).state)

        // 2. Pending.rollback() failing mid-rollback does not set rolledBack and succeeds on retry
        val parent2 = temp.newFolder("parent-pending-retry")
        val target2 = File(parent2, "com.example.app").apply { mkdirs() }
        val stage2 = File(parent2, ".databackup-retry").apply { mkdirs() }
        val tree2 = File(stage2, "new").apply { mkdirs() }
        val old2 = File(stage2, "old").apply { mkdirs() }
        File(target2, "a.txt").writeText("old-a")
        File(target2, "b.txt").writeText("old-b")
        File(tree2, "a.txt").writeText("new-a")
        File(tree2, "b.txt").writeText("new-b")
        val journal2 = File(stage2, SnapshotInstaller.JOURNAL_FILE_NAME)

        var failAtRename: Int? = null
        var callCount = 0
        val pending2 = SnapshotInstaller.publish(
            tree = tree2,
            target = target2,
            old = old2,
            clean = true,
            protectedNames = emptySet(),
            isDirectory = { it.isDirectory },
            journalFile = journal2,
            rename = { from, to ->
                callCount++
                if (failAtRename == callCount) error("injected rollback failure")
                check(from.renameTo(to)) { "Rename failed: $from -> $to" }
            },
        )

        callCount = 0
        failAtRename = 2
        val pendingFailure = runCatching { pending2.rollback() }.exceptionOrNull()
        assertTrue(pendingFailure is IllegalStateException)

        failAtRename = null
        pending2.rollback()
        assertEquals("old-a", File(target2, "a.txt").readText())
        assertEquals("old-b", File(target2, "b.txt").readText())
        assertEquals("new-a", File(tree2, "a.txt").readText())
        assertEquals("new-b", File(tree2, "b.txt").readText())

        // 3. Pending.rollback() throws loudly if journalFile was unexpectedly removed
        val parent3 = temp.newFolder("parent-missing-journal")
        val target3 = File(parent3, "com.example.app").apply { mkdirs() }
        val stage3 = File(parent3, ".databackup-missing").apply { mkdirs() }
        val tree3 = File(stage3, "new").apply { mkdirs() }
        val old3 = File(stage3, "old").apply { mkdirs() }
        File(target3, "a.txt").writeText("old-a")
        File(tree3, "a.txt").writeText("new-a")
        val journal3 = File(stage3, SnapshotInstaller.JOURNAL_FILE_NAME)
        val pending3 = SnapshotInstaller.publish(
            tree = tree3,
            target = target3,
            old = old3,
            clean = true,
            protectedNames = emptySet(),
            isDirectory = { it.isDirectory },
            journalFile = journal3,
        )
        assertTrue(journal3.delete())
        val missingEx = runCatching { pending3.rollback() }.exceptionOrNull()
        assertTrue(missingEx is IllegalStateException)
        assertTrue(missingEx!!.message!!.contains("Rollback journal missing"))
    }

    @Test
    fun crashAfterAllMovesRolledBackBeforeRolledBackStateRetriesIdempotently() {
        val (target, tree, old) = setupStageAndTarget()
        File(target, "a.txt").writeText("old-a")
        File(target, "b.txt").writeText("old-b")
        File(target, "only-old.txt").writeText("keep-old")
        File(tree, "a.txt").writeText("new-a")
        File(tree, "b.txt").writeText("new-b")
        File(tree, "only-new.txt").writeText("drop-new")
        val journalFile = File(old.parentFile!!, SnapshotInstaller.JOURNAL_FILE_NAME)
        val savedDirs = listOf(
            SnapshotInstaller.DirectoryMetadata(target.path, 4096L, 1700000100L, 0x1c0, 1000, 1000),
        )

        SnapshotInstaller.publish(
            tree = tree,
            target = target,
            old = old,
            clean = true,
            protectedNames = emptySet(),
            isDirectory = { it.isDirectory },
            journalFile = journalFile,
            previousDirectories = savedDirs,
        )

        // First rollback completes ALL moves (2 replacement pairs + 1 pure delete + 1 pure add)
        // and then simulates a crash in restoreDirectories BEFORE ROLLED_BACK is appended.
        val crash = runCatching {
            SnapshotInstaller.rollbackFromJournal(
                journalFile = journalFile,
                restoreDirectories = { error("simulated crash after all moves before ROLLED_BACK") },
            )
        }.exceptionOrNull()
        assertTrue(crash is IllegalStateException)
        assertEquals(SnapshotInstaller.JournalState.PUBLISHED, SnapshotInstaller.readJournalSummary(journalFile).state)
        assertEquals("old-a", File(target, "a.txt").readText())
        assertEquals("old-b", File(target, "b.txt").readText())
        assertEquals("keep-old", File(target, "only-old.txt").readText())
        assertFalse(File(target, "only-new.txt").exists())
        assertEquals("new-a", File(tree, "a.txt").readText())
        assertEquals("new-b", File(tree, "b.txt").readText())
        assertEquals("drop-new", File(tree, "only-new.txt").readText())
        assertTrue(old.listFiles().orEmpty().isEmpty())

        // Retry succeeds idempotently with zero additional renames, restores dirs, and appends ROLLED_BACK.
        var retryRenames = 0
        val restoredDirs = mutableListOf<SnapshotInstaller.DirectoryMetadata>()
        val retried = SnapshotInstaller.rollbackFromJournal(
            journalFile = journalFile,
            rename = { from, to ->
                retryRenames++
                check(from.renameTo(to)) { "Rename failed: $from -> $to" }
            },
            restoreDirectories = { restoredDirs.addAll(it) },
        )
        assertTrue(retried)
        assertEquals(0, retryRenames)
        assertEquals(savedDirs, restoredDirs)
        assertEquals("old-a", File(target, "a.txt").readText())
        assertEquals("old-b", File(target, "b.txt").readText())
        assertEquals("keep-old", File(target, "only-old.txt").readText())
        assertFalse(File(target, "only-new.txt").exists())
        assertEquals("new-a", File(tree, "a.txt").readText())
        assertEquals("new-b", File(tree, "b.txt").readText())
        assertEquals("drop-new", File(tree, "only-new.txt").readText())
        assertEquals(SnapshotInstaller.JournalState.ROLLED_BACK, SnapshotInstaller.readJournalSummary(journalFile).state)

        // Third call is a no-op because the journal is already ROLLED_BACK.
        assertFalse(SnapshotInstaller.rollbackFromJournal(journalFile))
    }

    @Test
    fun crashMidRollbackRightAfterReplacementPairCompletesRetriesIdempotently() {
        val (target, tree, old) = setupStageAndTarget()
        File(target, "a.txt").writeText("old-a")
        File(target, "b.txt").writeText("old-b")
        File(tree, "a.txt").writeText("new-a")
        File(tree, "b.txt").writeText("new-b")
        val journalFile = File(old.parentFile!!, SnapshotInstaller.JOURNAL_FILE_NAME)

        SnapshotInstaller.publish(
            tree = tree,
            target = target,
            old = old,
            clean = true,
            protectedNames = emptySet(),
            isDirectory = { it.isDirectory },
            journalFile = journalFile,
        )

        // 2 replacement pairs = 4 renames during rollback:
        // rename 1 & 2 complete the first pair in reverse order (both target and tree exist, old/<k> gone);
        // rename 3 fails before the second pair begins.
        var rollbackRenames = 0
        val crash = runCatching {
            SnapshotInstaller.rollbackFromJournal(
                journalFile = journalFile,
                rename = { from, to ->
                    rollbackRenames++
                    if (rollbackRenames == 3) error("simulated crash after first replacement pair")
                    check(from.renameTo(to)) { "Rename failed: $from -> $to" }
                },
            )
        }.exceptionOrNull()
        assertTrue(crash is IllegalStateException)
        assertEquals(SnapshotInstaller.JournalState.PUBLISHED, SnapshotInstaller.readJournalSummary(journalFile).state)

        // Exactly one replacement pair is completely rolled back (both target and tree exist)
        // while the other pair still has its evicted original in old/.
        val aRolledBack = File(tree, "a.txt").exists() && File(target, "a.txt").readText() == "old-a"
        val bRolledBack = File(tree, "b.txt").exists() && File(target, "b.txt").readText() == "old-b"
        assertTrue("Expected exactly one pair rolled back before crash", aRolledBack xor bRolledBack)
        assertEquals(1, old.listFiles().orEmpty().size)

        // Retry must skip the completed pair idempotently and finish the remaining pair.
        assertTrue(SnapshotInstaller.rollbackFromJournal(journalFile))
        assertEquals("old-a", File(target, "a.txt").readText())
        assertEquals("old-b", File(target, "b.txt").readText())
        assertEquals("new-a", File(tree, "a.txt").readText())
        assertEquals("new-b", File(tree, "b.txt").readText())
        assertTrue(old.listFiles().orEmpty().isEmpty())
        assertEquals(SnapshotInstaller.JournalState.ROLLED_BACK, SnapshotInstaller.readJournalSummary(journalFile).state)
    }

    @Test
    fun crashAfterNestedDirtyMergeRollbackBeforeRolledBackStateRetriesIdempotently() {
        val (target, tree, old) = setupStageAndTarget()
        val targetSub = File(target, "sub").apply { mkdirs() }
        val treeSub = File(tree, "sub").apply { mkdirs() }
        File(targetSub, "replace.txt").writeText("old-nested")
        File(targetSub, "keep.txt").writeText("keep-nested")
        File(treeSub, "replace.txt").writeText("new-nested")
        File(treeSub, "add.txt").writeText("add-nested")
        val journalFile = File(old.parentFile!!, SnapshotInstaller.JOURNAL_FILE_NAME)
        val savedDirs = listOf(
            SnapshotInstaller.DirectoryMetadata(target.path, 4096L, 1700000200L, 0x1c0, 1000, 1000),
            SnapshotInstaller.DirectoryMetadata(targetSub.path, 4096L, 1700000201L, 0x1c0, 1000, 1000),
        )

        SnapshotInstaller.publish(
            tree = tree,
            target = target,
            old = old,
            clean = false,
            protectedNames = emptySet(),
            isDirectory = { it.isDirectory },
            journalFile = journalFile,
            previousDirectories = savedDirs,
        )
        assertEquals("new-nested", File(targetSub, "replace.txt").readText())
        assertEquals("keep-nested", File(targetSub, "keep.txt").readText())
        assertEquals("add-nested", File(targetSub, "add.txt").readText())

        // Roll back all moves without writing ROLLED_BACK (simulating crash before appendJournalState).
        SnapshotInstaller.rollbackMovesFromJournal(journalFile, old)
        assertEquals(SnapshotInstaller.JournalState.PUBLISHED, SnapshotInstaller.readJournalSummary(journalFile).state)
        assertEquals("old-nested", File(targetSub, "replace.txt").readText())
        assertEquals("new-nested", File(treeSub, "replace.txt").readText())
        assertEquals("keep-nested", File(targetSub, "keep.txt").readText())
        assertFalse(File(targetSub, "add.txt").exists())
        assertEquals("add-nested", File(treeSub, "add.txt").readText())

        val restoredDirs = mutableListOf<SnapshotInstaller.DirectoryMetadata>()
        assertTrue(
            SnapshotInstaller.rollbackFromJournal(
                journalFile = journalFile,
                restoreDirectories = { restoredDirs.addAll(it) },
            )
        )
        assertEquals(savedDirs, restoredDirs)
        assertEquals("old-nested", File(targetSub, "replace.txt").readText())
        assertEquals("new-nested", File(treeSub, "replace.txt").readText())
        assertEquals("keep-nested", File(targetSub, "keep.txt").readText())
        assertFalse(File(targetSub, "add.txt").exists())
        assertEquals(SnapshotInstaller.JournalState.ROLLED_BACK, SnapshotInstaller.readJournalSummary(journalFile).state)
        assertFalse(SnapshotInstaller.rollbackFromJournal(journalFile))
    }

    @Test
    fun pendingRollbackWithoutJournalRetriesIdempotentlyAfterReplacementPairCompletes() {
        val (target, tree, old) = setupStageAndTarget()
        File(target, "a.txt").writeText("old-a")
        File(target, "b.txt").writeText("old-b")
        File(tree, "a.txt").writeText("new-a")
        File(tree, "b.txt").writeText("new-b")

        var failAtCall: Int? = null
        var renameCalls = 0
        val pending = SnapshotInstaller.publish(
            tree = tree,
            target = target,
            old = old,
            clean = true,
            protectedNames = emptySet(),
            isDirectory = { it.isDirectory },
            journalFile = null,
            rename = { from, to ->
                renameCalls++
                if (failAtCall == renameCalls) error("injected failure after first replacement pair")
                check(from.renameTo(to)) { "Rename failed: $from -> $to" }
            },
        )

        // Fail on 3rd rollback rename (after the first replacement pair finishes both renames).
        renameCalls = 0
        failAtCall = 3
        val failure = runCatching { pending.rollback() }.exceptionOrNull()
        assertTrue(failure is IllegalStateException)

        val aRolledBack = File(tree, "a.txt").exists() && File(target, "a.txt").readText() == "old-a"
        val bRolledBack = File(tree, "b.txt").exists() && File(target, "b.txt").readText() == "old-b"
        assertTrue("Expected exactly one pair rolled back before crash", aRolledBack xor bRolledBack)

        // Retry completes remaining pair and is idempotent on subsequent calls.
        failAtCall = null
        pending.rollback()
        assertEquals("old-a", File(target, "a.txt").readText())
        assertEquals("old-b", File(target, "b.txt").readText())
        assertEquals("new-a", File(tree, "a.txt").readText())
        assertEquals("new-b", File(tree, "b.txt").readText())
        assertTrue(old.listFiles().orEmpty().isEmpty())

        pending.rollback()
    }

    @Test
    fun genuineRollbackInconsistenciesStillThrowIllegalStateException() {
        // 1. Replacement pair where all 3 (staged, target, evicted) exist
        run {
            val (target, tree, old) = setupStageAndTarget()
            val staged = File(tree, "dup.txt").apply { writeText("new") }
            val targetFile = File(target, "dup.txt").apply { writeText("target") }
            val evicted = File(old, "0").apply { writeText("old") }
            val journalFile = File(old.parentFile!!, SnapshotInstaller.JOURNAL_FILE_NAME)
            SnapshotInstaller.JournalWriter(journalFile).use { w ->
                w.writeHeader(old.parentFile!!, target, old, tree, clean = true)
                w.writeMove(targetFile, evicted)
                w.writeMove(staged, targetFile)
                w.writeState(SnapshotInstaller.JournalState.PUBLISHED)
            }
            val ex = runCatching { SnapshotInstaller.rollbackFromJournal(journalFile) }.exceptionOrNull()
            assertTrue("Expected IllegalStateException when all 3 exist, got $ex", ex is IllegalStateException)
            assertTrue(ex!!.message!!.contains("Rollback inconsistent"))
        }

        // 2. Replacement pair where staged and evicted are both missing (!t && x && !o)
        run {
            val (target, tree, old) = setupStageAndTarget()
            val staged = File(tree, "missing.txt")
            val targetFile = File(target, "missing.txt").apply { writeText("only-target") }
            val evicted = File(old, "0")
            val journalFile = File(old.parentFile!!, SnapshotInstaller.JOURNAL_FILE_NAME)
            SnapshotInstaller.JournalWriter(journalFile).use { w ->
                w.writeHeader(old.parentFile!!, target, old, tree, clean = true)
                w.writeMove(targetFile, evicted)
                w.writeMove(staged, targetFile)
                w.writeState(SnapshotInstaller.JournalState.PUBLISHED)
            }
            val ex = runCatching { SnapshotInstaller.rollbackFromJournal(journalFile) }.exceptionOrNull()
            assertTrue("Expected IllegalStateException when !t && x && !o, got $ex", ex is IllegalStateException)
            assertTrue(ex!!.message!!.contains("Rollback inconsistent"))
        }

        // 3. Remaining inconsistent replacement pair states via rollbackMoves:
        //    (t && !x && !o), (!t && !x && o), (!t && !x && !o)
        run {
            val (target, tree, old) = setupStageAndTarget()
            val staged = File(tree, "x.txt")
            val targetFile = File(target, "x.txt")
            val evicted = File(old, "0")
            val moves = listOf(
                SnapshotInstaller.MoveRecord(targetFile.path, evicted.path),
                SnapshotInstaller.MoveRecord(staged.path, targetFile.path),
            )
            val invalidStates = listOf(
                setOf(staged.path),
                setOf(evicted.path),
                emptySet(),
            )
            for (present in invalidStates) {
                val ex = runCatching {
                    SnapshotInstaller.rollbackMoves(
                        moves = moves,
                        old = old,
                        exists = { it.path in present },
                        rename = { _, _ -> error("rename must not run on inconsistent state") },
                    )
                }.exceptionOrNull()
                assertTrue("Expected IllegalStateException for state=$present, got $ex", ex is IllegalStateException)
                assertTrue(ex!!.message!!.contains("Rollback inconsistent"))
            }
        }

        // 4. Pure addition move where BOTH from and to exist
        run {
            val (target, tree, old) = setupStageAndTarget()
            val staged = File(tree, "added.txt").apply { writeText("staged") }
            val targetFile = File(target, "added.txt").apply { writeText("target") }
            val journalFile = File(old.parentFile!!, SnapshotInstaller.JOURNAL_FILE_NAME)
            SnapshotInstaller.JournalWriter(journalFile).use { w ->
                w.writeHeader(old.parentFile!!, target, old, tree, clean = true)
                w.writeMove(staged, targetFile)
                w.writeState(SnapshotInstaller.JournalState.PUBLISHED)
            }
            val ex = runCatching { SnapshotInstaller.rollbackFromJournal(journalFile) }.exceptionOrNull()
            assertTrue("Expected IllegalStateException for pure add with both existing, got $ex", ex is IllegalStateException)
            assertTrue(ex!!.message!!.contains("Rollback inconsistent: both"))
        }
    }
}
