package com.xayah.core.rootservice.impl

import com.xayah.core.util.SnapshotInstaller
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File
import java.io.IOException

class SnapshotInstallJournalRecoveryTest {
    @get:Rule
    val temp = TemporaryFolder()

    private fun createStage(parent: File, name: String): Triple<File, File, File> {
        val stage = File(parent, name).apply { mkdirs() }
        val tree = File(stage, "new").apply { mkdirs() }
        val old = File(stage, "old").apply { mkdirs() }
        return Triple(stage, tree, old)
    }

    private fun writeLargeWal(
        journalFile: File,
        stage: File,
        target: File,
        old: File,
        tree: File,
        dirCount: Int,
        moveCount: Int,
        terminalState: SnapshotInstaller.JournalState?,
        truncatedUtf8Tail: Boolean = false,
    ) {
        journalFile.bufferedWriter(Charsets.UTF_8, 64 * 1024).use { writer ->
            writer.write(
                """{"type":"HEADER","version":1,"stage":"${stage.path}","target":"${target.path}","old":"${old.path}","tree":"${tree.path}","clean":false}"""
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
                    """{"type":"MOVE","from":"${target.path}/item_$i","to":"${old.path}/$i"}"""
                )
                writer.newLine()
            }
            if (terminalState != null && terminalState != SnapshotInstaller.JournalState.PUBLISHING) {
                writer.write("""{"type":"${terminalState.name}"}""")
                writer.newLine()
            }
        }
        if (truncatedUtf8Tail) {
            val partial = "{\"type\":\"MOVE\",\"from\":\"${target.path}/".toByteArray(Charsets.UTF_8) +
                byteArrayOf(0xF0.toByte(), 0x9F.toByte()) // truncated 4-byte emoji
            journalFile.appendBytes(partial)
        }
    }

    @Test
    fun recoverPendingJournalsForTargetSkipsOtherTargetAndRecoversMatchingStages() {
        val parent = temp.newFolder("parent")
        val target = File(parent, "com.example.target").apply { mkdirs() }
        val otherTarget = File(parent, "com.example.other").apply { mkdirs() }

        // 1. Current active stage (excluded from recovery)
        val (excludeStage, excludeTree, excludeOld) = createStage(parent, ".databackup-exclude")
        File(excludeStage, SnapshotInstaller.JOURNAL_FILE_NAME).writeText(
            """{"type":"HEADER","version":1,"stage":"${excludeStage.path}","target":"${target.path}","old":"${excludeOld.path}","tree":"${excludeTree.path}","clean":true}""" + "\n"
        )

        // 2. Unrelated target stage with corrupt body AFTER header: must be skipped after O(1) header check
        val (otherStage, otherTree, otherOld) = createStage(parent, ".databackup-other")
        File(otherStage, SnapshotInstaller.JOURNAL_FILE_NAME).writeText(
            """{"type":"HEADER","version":1,"stage":"${otherStage.path}","target":"${otherTarget.path}","old":"${otherOld.path}","tree":"${otherTree.path}","clean":true}""" +
                "\n{corrupt-body-line-should-not-be-read\n{\"type\":\"PUBLISHED\"}\n"
        )

        // 3. Invalid stage directory (fails isValidStage predicate): must be ignored
        val (invalidStage, _, _) = createStage(parent, "not-a-stage")
        File(invalidStage, SnapshotInstaller.JOURNAL_FILE_NAME).writeText("corrupt-ignored")

        // 4. Already COMMITTED stage for target: no rollback, deleted
        val (committedStage, committedTree, committedOld) = createStage(parent, ".databackup-committed")
        File(committedStage, SnapshotInstaller.JOURNAL_FILE_NAME).writeText(
            """{"type":"HEADER","version":1,"stage":"${committedStage.path}","target":"${target.path}","old":"${committedOld.path}","tree":"${committedTree.path}","clean":true}""" +
                "\n{\"type\":\"COMMITTED\"}\n"
        )

        // 5. Already ROLLED_BACK stage for target: no rollback, deleted
        val (rolledBackStage, rolledBackTree, rolledBackOld) = createStage(parent, ".databackup-rolledback")
        File(rolledBackStage, SnapshotInstaller.JOURNAL_FILE_NAME).writeText(
            """{"type":"HEADER","version":1,"stage":"${rolledBackStage.path}","target":"${target.path}","old":"${rolledBackOld.path}","tree":"${rolledBackTree.path}","clean":true}""" +
                "\n{\"type\":\"ROLLED_BACK\"}\n"
        )

        // 6. Unfinished PUBLISHED stage for target: must roll back files + dir metadata, warn, and delete
        val (unfinishedStage, unfinishedTree, unfinishedOld) = createStage(parent, ".databackup-unfinished")
        File(target, "a.txt").writeText("old-a")
        File(target, "only-old.txt").writeText("keep-old")
        File(unfinishedTree, "a.txt").writeText("new-a")
        File(unfinishedTree, "only-new.txt").writeText("drop-new")
        val savedDirs = listOf(
            SnapshotInstaller.DirectoryMetadata(target.path, 4096L, 1700000001L, 0x1c0, 1000, 1000)
        )
        val unfinishedJournal = File(unfinishedStage, SnapshotInstaller.JOURNAL_FILE_NAME)
        SnapshotInstaller.publish(
            tree = unfinishedTree,
            target = target,
            old = unfinishedOld,
            clean = true,
            protectedNames = emptySet(),
            isDirectory = { it.isDirectory },
            journalFile = unfinishedJournal,
            previousDirectories = savedDirs,
        )
        assertEquals("new-a", File(target, "a.txt").readText())
        assertFalse(File(target, "only-old.txt").exists())

        val warnings = mutableListOf<String>()
        val restoredDirs = mutableListOf<Pair<String, SnapshotInstaller.DirectoryMetadata>>()
        val deletedStages = mutableListOf<String>()

        SnapshotInstallJournalRecovery.recoverPendingJournalsForTarget(
            target = target,
            excludeStage = excludeStage,
            isValidStage = { it.isDirectory && it.name.startsWith(".databackup-") },
            exists = SnapshotInstaller::defaultExists,
            rename = { from, to -> check(from.renameTo(to)) { "Rename failed: $from -> $to" } },
            restoreDirectories = { stage, dirs -> dirs.forEach { restoredDirs.add(stage to it) } },
            deleteStage = { path ->
                deletedStages.add(path)
                File(path).deleteRecursively()
            },
            onWarn = { warnings.add(it) },
        )

        assertEquals("old-a", File(target, "a.txt").readText())
        assertEquals("keep-old", File(target, "only-old.txt").readText())
        assertFalse(File(target, "only-new.txt").exists())
        assertEquals(listOf(unfinishedStage.path to savedDirs.first()), restoredDirs)
        assertEquals(1, warnings.size)
        assertTrue(warnings.first().contains("PUBLISHED"))

        // Excluded, other-target, and invalid stages remain untouched; target's old stages are deleted.
        assertTrue(excludeStage.exists())
        assertTrue(otherStage.exists())
        assertTrue(invalidStage.exists())
        assertFalse(committedStage.exists())
        assertFalse(rolledBackStage.exists())
        assertFalse(unfinishedStage.exists())
        assertEquals(
            setOf(committedStage.path, rolledBackStage.path, unfinishedStage.path),
            deletedStages.toSet(),
        )
    }

    @Test
    fun recoverPendingJournalsForTargetBlocksAndPreservesCorruptJournals() {
        // Case 1: Corrupt header blocks restore and leaves stage intact.
        val parent1 = temp.newFolder("parent-corrupt-header")
        val target1 = File(parent1, "com.example.app").apply { mkdirs() }
        val (exclude1, _, _) = createStage(parent1, ".databackup-exclude")
        val (corruptHeaderStage, _, _) = createStage(parent1, ".databackup-corrupt-header")
        File(corruptHeaderStage, SnapshotInstaller.JOURNAL_FILE_NAME).writeText("{not-json\n{also-bad\n")

        val errors1 = mutableListOf<String>()
        val deleted1 = mutableListOf<String>()
        val ex1 = runCatching {
            SnapshotInstallJournalRecovery.recoverPendingJournalsForTarget(
                target = target1,
                excludeStage = exclude1,
                isValidStage = { it.isDirectory && it.name.startsWith(".databackup-") },
                exists = SnapshotInstaller::defaultExists,
                rename = { from, to -> check(from.renameTo(to)) },
                restoreDirectories = { _, _ -> },
                deleteStage = { deleted1.add(it); true },
                onError = { msg, _ -> errors1.add(msg) },
            )
        }.exceptionOrNull()
        assertTrue(ex1 is IOException)
        assertEquals(1, errors1.size)
        assertTrue(deleted1.isEmpty())
        assertTrue(corruptHeaderStage.exists())

        // Case 2: Valid header matching target, but corrupt non-tail body line blocks restore.
        val parent2 = temp.newFolder("parent-corrupt-body")
        val target2 = File(parent2, "com.example.app").apply { mkdirs() }
        val (exclude2, _, _) = createStage(parent2, ".databackup-exclude")
        val (corruptBodyStage, tree2, old2) = createStage(parent2, ".databackup-corrupt-body")
        File(corruptBodyStage, SnapshotInstaller.JOURNAL_FILE_NAME).writeText(
            """{"type":"HEADER","version":1,"stage":"${corruptBodyStage.path}","target":"${target2.path}","old":"${old2.path}","tree":"${tree2.path}","clean":true}""" +
                "\n{bad-middle-line\n{\"type\":\"PUBLISHED\"}\n"
        )

        val errors2 = mutableListOf<String>()
        val deleted2 = mutableListOf<String>()
        val ex2 = runCatching {
            SnapshotInstallJournalRecovery.recoverPendingJournalsForTarget(
                target = target2,
                excludeStage = exclude2,
                isValidStage = { it.isDirectory && it.name.startsWith(".databackup-") },
                exists = SnapshotInstaller::defaultExists,
                rename = { from, to -> check(from.renameTo(to)) },
                restoreDirectories = { _, _ -> },
                deleteStage = { deleted2.add(it); true },
                onError = { msg, _ -> errors2.add(msg) },
            )
        }.exceptionOrNull()
        assertTrue(ex2 is IOException)
        assertEquals(1, errors2.size)
        assertTrue(deleted2.isEmpty())
        assertTrue(corruptBodyStage.exists())
    }

    @Test
    fun finishFromJournalHandlesRestartStatesAndRollbackErrors() {
        val parent = temp.newFolder("parent-finish")
        val target = File(parent, "com.example.app").apply { mkdirs() }

        // Missing journal -> false
        val emptyStage = File(parent, ".databackup-empty").apply { mkdirs() }
        assertFalse(
            SnapshotInstallJournalRecovery.finishFromJournal(
                stage = emptyStage.path,
                commit = true,
                exists = SnapshotInstaller::defaultExists,
                rename = { from, to -> check(from.renameTo(to)) },
                restoreDirectories = {},
            )
        )

        // PUBLISHED -> commit=true transitions to COMMITTED; repeated commit=true is true; commit=false is false
        val (commitStage, commitTree, commitOld) = createStage(parent, ".databackup-commit")
        File(target, "f.txt").writeText("old-f")
        File(commitTree, "f.txt").writeText("new-f")
        val commitJournal = File(commitStage, SnapshotInstaller.JOURNAL_FILE_NAME)
        SnapshotInstaller.publish(
            tree = commitTree,
            target = target,
            old = commitOld,
            clean = true,
            protectedNames = emptySet(),
            isDirectory = { it.isDirectory },
            journalFile = commitJournal,
        )
        assertTrue(
            SnapshotInstallJournalRecovery.finishFromJournal(
                stage = commitStage.path,
                commit = true,
                exists = SnapshotInstaller::defaultExists,
                rename = { from, to -> check(from.renameTo(to)) },
                restoreDirectories = {},
            )
        )
        assertEquals(SnapshotInstaller.JournalState.COMMITTED, SnapshotInstaller.readJournalSummary(commitJournal).state)
        assertTrue(
            SnapshotInstallJournalRecovery.finishFromJournal(
                stage = commitStage.path,
                commit = true,
                exists = SnapshotInstaller::defaultExists,
                rename = { from, to -> check(from.renameTo(to)) },
                restoreDirectories = {},
            )
        )
        assertFalse(
            SnapshotInstallJournalRecovery.finishFromJournal(
                stage = commitStage.path,
                commit = false,
                exists = SnapshotInstaller::defaultExists,
                rename = { from, to -> check(from.renameTo(to)) },
                restoreDirectories = {},
            )
        )

        // PUBLISHING -> commit=true returns false; commit=false rolls back and returns true; repeat returns true
        val (publishingStage, publishingTree, publishingOld) = createStage(parent, ".databackup-publishing")
        val oldFile = File(target, "f.txt")
        val movedOld = File(publishingOld, "0")
        assertTrue(oldFile.renameTo(movedOld))
        val pubJournal = File(publishingStage, SnapshotInstaller.JOURNAL_FILE_NAME)
        pubJournal.writeText(
            """{"type":"HEADER","version":1,"stage":"${publishingStage.path}","target":"${target.path}","old":"${publishingOld.path}","tree":"${publishingTree.path}","clean":true}""" + "\n" +
                """{"type":"MOVE","from":"${oldFile.path}","to":"${movedOld.path}"}""" + "\n"
        )
        assertFalse(
            SnapshotInstallJournalRecovery.finishFromJournal(
                stage = publishingStage.path,
                commit = true,
                exists = SnapshotInstaller::defaultExists,
                rename = { from, to -> check(from.renameTo(to)) },
                restoreDirectories = {},
            )
        )
        assertTrue(
            SnapshotInstallJournalRecovery.finishFromJournal(
                stage = publishingStage.path,
                commit = false,
                exists = SnapshotInstaller::defaultExists,
                rename = { from, to -> check(from.renameTo(to)) },
                restoreDirectories = {},
            )
        )
        assertEquals("new-f", oldFile.readText())
        assertEquals(SnapshotInstaller.JournalState.ROLLED_BACK, SnapshotInstaller.readJournalSummary(pubJournal).state)
        assertTrue(
            SnapshotInstallJournalRecovery.finishFromJournal(
                stage = publishingStage.path,
                commit = false,
                exists = SnapshotInstaller::defaultExists,
                rename = { from, to -> check(from.renameTo(to)) },
                restoreDirectories = {},
            )
        )
        assertFalse(
            SnapshotInstallJournalRecovery.finishFromJournal(
                stage = publishingStage.path,
                commit = true,
                exists = SnapshotInstaller::defaultExists,
                rename = { from, to -> check(from.renameTo(to)) },
                restoreDirectories = {},
            )
        )

        // Rollback failure wraps into IOException, calls onError, and does not mark ROLLED_BACK
        val (failStage, failTree, failOld) = createStage(parent, ".databackup-fail")
        val failJournal = File(failStage, SnapshotInstaller.JOURNAL_FILE_NAME)
        failJournal.writeText(
            """{"type":"HEADER","version":1,"stage":"${failStage.path}","target":"${target.path}","old":"${failOld.path}","tree":"${failTree.path}","clean":true}""" + "\n" +
                """{"type":"MOVE","from":"${target.path}/x","to":"${failOld.path}/0"}""" + "\n" +
                """{"type":"PUBLISHED"}""" + "\n"
        )
        val errors = mutableListOf<String>()
        val failEx = runCatching {
            SnapshotInstallJournalRecovery.finishFromJournal(
                stage = failStage.path,
                commit = false,
                exists = { file -> file.parentFile?.path == failOld.path },
                rename = { _, _ -> error("injected rename failure") },
                restoreDirectories = {},
                onError = { msg, _ -> errors.add(msg) },
            )
        }.exceptionOrNull()
        assertTrue(failEx is IOException)
        assertEquals(1, errors.size)
        assertEquals(SnapshotInstaller.JournalState.PUBLISHED, SnapshotInstaller.readJournalSummary(failJournal).state)
    }

    @Test
    fun largeScaleRecoveryAndFinishFallbackStreamWithBoundedBatches() {
        val parent = temp.newFolder("parent-large")
        val target = File(parent, "com.example.large").apply { mkdirs() }
        val (excludeStage, _, _) = createStage(parent, ".databackup-exclude")
        val moveCount = 60_000
        val dirCount = 300

        // 1. Large WAL finishFromJournal(commit = true) after RootService restart
        val (commitStage, commitTree, commitOld) = createStage(parent, ".databackup-large-commit")
        val commitJournal = File(commitStage, SnapshotInstaller.JOURNAL_FILE_NAME)
        writeLargeWal(commitJournal, commitStage, target, commitOld, commitTree, dirCount, moveCount, SnapshotInstaller.JournalState.PUBLISHED)
        assertTrue(
            SnapshotInstallJournalRecovery.finishFromJournal(
                stage = commitStage.path,
                commit = true,
                exists = { false },
                rename = { _, _ -> error("commit must not rename") },
                restoreDirectories = { error("commit must not restore directories") },
            )
        )
        assertEquals(SnapshotInstaller.JournalState.COMMITTED, SnapshotInstaller.readJournalSummary(commitJournal).state)

        // 2. Large WAL finishFromJournal(commit = false) with truncated UTF-8 tail
        val (rollbackStage, rollbackTree, rollbackOld) = createStage(parent, ".databackup-large-rollback")
        val rollbackJournal = File(rollbackStage, SnapshotInstaller.JOURNAL_FILE_NAME)
        writeLargeWal(
            rollbackJournal,
            rollbackStage,
            target,
            rollbackOld,
            rollbackTree,
            dirCount,
            moveCount,
            terminalState = SnapshotInstaller.JournalState.PUBLISHING,
            truncatedUtf8Tail = true,
        )
        var nextExpectedMove = moveCount - 1
        var nextExpectedDir = 0
        var maxDirBatch = 0
        assertTrue(
            SnapshotInstallJournalRecovery.finishFromJournal(
                stage = rollbackStage.path,
                commit = false,
                exists = { file -> file.parentFile?.path == rollbackOld.path },
                rename = { toFile, fromFile ->
                    assertEquals("${rollbackOld.path}/$nextExpectedMove", toFile.path)
                    assertEquals("${target.path}/item_$nextExpectedMove", fromFile.path)
                    nextExpectedMove--
                },
                restoreDirectories = { batch ->
                    assertTrue("Expected batch <= 128, actual=${batch.size}", batch.size <= 128)
                    if (batch.size > maxDirBatch) maxDirBatch = batch.size
                    batch.forEach { dir ->
                        assertEquals("${target.path}/dir_$nextExpectedDir", dir.path)
                        nextExpectedDir++
                    }
                },
            )
        )
        assertEquals(-1, nextExpectedMove)
        assertEquals(dirCount, nextExpectedDir)
        assertEquals(128, maxDirBatch)
        assertEquals(SnapshotInstaller.JournalState.ROLLED_BACK, SnapshotInstaller.readJournalSummary(rollbackJournal).state)

        // 3. Large WAL target scan recovery via recoverPendingJournalsForTarget
        val (scanStage, scanTree, scanOld) = createStage(parent, ".databackup-large-scan")
        val scanJournal = File(scanStage, SnapshotInstaller.JOURNAL_FILE_NAME)
        writeLargeWal(scanJournal, scanStage, target, scanOld, scanTree, dirCount, moveCount, SnapshotInstaller.JournalState.PUBLISHED)

        var scanExpectedMove = moveCount - 1
        var scanExpectedDir = 0
        var scanMaxBatch = 0
        val deleted = mutableListOf<String>()

        SnapshotInstallJournalRecovery.recoverPendingJournalsForTarget(
            target = target,
            excludeStage = excludeStage,
            isValidStage = { it.isDirectory && it.name.startsWith(".databackup-") },
            exists = { file -> file.parentFile?.path == scanOld.path },
            rename = { toFile, fromFile ->
                assertEquals("${scanOld.path}/$scanExpectedMove", toFile.path)
                assertEquals("${target.path}/item_$scanExpectedMove", fromFile.path)
                scanExpectedMove--
            },
            restoreDirectories = { stage, batch ->
                assertEquals(scanStage.path, stage)
                assertTrue("Expected batch <= 128, actual=${batch.size}", batch.size <= 128)
                if (batch.size > scanMaxBatch) scanMaxBatch = batch.size
                batch.forEach { dir ->
                    assertEquals("${target.path}/dir_$scanExpectedDir", dir.path)
                    scanExpectedDir++
                }
            },
            deleteStage = { path ->
                deleted.add(path)
                File(path).deleteRecursively()
            },
        )
        assertEquals(-1, scanExpectedMove)
        assertEquals(dirCount, scanExpectedDir)
        assertEquals(128, scanMaxBatch)
        assertEquals(
            setOf(commitStage.path, rollbackStage.path, scanStage.path),
            deleted.toSet(),
        )
    }

    @Test
    fun recoverPendingJournalsForTargetPreservesStageWhenRollbackFailsAndRecoversOnRetry() {
        val parent = temp.newFolder("parent-rollback-failure")
        val target = File(parent, "com.example.fail").apply { mkdirs() }
        val (excludeStage, _, _) = createStage(parent, ".databackup-exclude")
        val (unfinishedStage, unfinishedTree, unfinishedOld) = createStage(parent, ".databackup-unfinished")

        File(target, "a.txt").writeText("old-a")
        File(target, "b.txt").writeText("old-b")
        File(unfinishedTree, "a.txt").writeText("new-a")
        File(unfinishedTree, "b.txt").writeText("new-b")
        val savedDirs = listOf(
            SnapshotInstaller.DirectoryMetadata(target.path, 4096L, 1700000002L, 0x1c0, 1000, 1000)
        )
        val unfinishedJournal = File(unfinishedStage, SnapshotInstaller.JOURNAL_FILE_NAME)
        SnapshotInstaller.publish(
            tree = unfinishedTree,
            target = target,
            old = unfinishedOld,
            clean = true,
            protectedNames = emptySet(),
            isDirectory = { it.isDirectory },
            journalFile = unfinishedJournal,
            previousDirectories = savedDirs,
        )

        val deletedOnFailure = mutableListOf<String>()
        var renameCalls = 0
        val failure = runCatching {
            SnapshotInstallJournalRecovery.recoverPendingJournalsForTarget(
                target = target,
                excludeStage = excludeStage,
                isValidStage = { it.isDirectory && it.name.startsWith(".databackup-") },
                exists = SnapshotInstaller::defaultExists,
                rename = { from, to ->
                    renameCalls++
                    if (renameCalls == 2) error("injected mid-rollback rename failure")
                    check(from.renameTo(to)) { "Rename failed: $from -> $to" }
                },
                restoreDirectories = { _, _ -> },
                deleteStage = { path ->
                    deletedOnFailure.add(path)
                    File(path).deleteRecursively()
                },
            )
        }.exceptionOrNull()
        assertTrue(failure is IllegalStateException)
        assertTrue("Stage must NOT be deleted when rollback fails", deletedOnFailure.isEmpty())
        assertTrue(unfinishedStage.exists())
        assertTrue(unfinishedJournal.exists())
        assertEquals(
            SnapshotInstaller.JournalState.PUBLISHED,
            SnapshotInstaller.readJournalSummary(unfinishedJournal).state,
        )

        // Second attempt completes rollback idempotently and then deletes the stage.
        val restoredDirs = mutableListOf<Pair<String, SnapshotInstaller.DirectoryMetadata>>()
        val deletedOnRetry = mutableListOf<String>()
        SnapshotInstallJournalRecovery.recoverPendingJournalsForTarget(
            target = target,
            excludeStage = excludeStage,
            isValidStage = { it.isDirectory && it.name.startsWith(".databackup-") },
            exists = SnapshotInstaller::defaultExists,
            rename = { from, to -> check(from.renameTo(to)) { "Rename failed: $from -> $to" } },
            restoreDirectories = { stage, dirs -> dirs.forEach { restoredDirs.add(stage to it) } },
            deleteStage = { path ->
                deletedOnRetry.add(path)
                File(path).deleteRecursively()
            },
        )
        assertEquals("old-a", File(target, "a.txt").readText())
        assertEquals("old-b", File(target, "b.txt").readText())
        assertEquals(listOf(unfinishedStage.path to savedDirs.first()), restoredDirs)
        assertEquals(listOf(unfinishedStage.path), deletedOnRetry)
        assertFalse(unfinishedStage.exists())
    }

    @Test
    fun recoverAndFinishFromJournalSucceedAfterAllReplacementMovesRolledBackBeforeRolledBackState() {
        // 1. recoverPendingJournalsForTarget after crash between move rollback completion and ROLLED_BACK
        val parent1 = temp.newFolder("parent-post-moves-recover")
        val target1 = File(parent1, "com.example.postmoves").apply { mkdirs() }
        val (exclude1, _, _) = createStage(parent1, ".databackup-exclude")
        val (stage1, tree1, old1) = createStage(parent1, ".databackup-unfinished")

        File(target1, "a.txt").writeText("old-a")
        File(target1, "b.txt").writeText("old-b")
        File(target1, "only-old.txt").writeText("keep-old")
        File(tree1, "a.txt").writeText("new-a")
        File(tree1, "b.txt").writeText("new-b")
        File(tree1, "only-new.txt").writeText("drop-new")
        val savedDirs1 = listOf(
            SnapshotInstaller.DirectoryMetadata(target1.path, 4096L, 1700000300L, 0x1c0, 1000, 1000),
        )
        val journal1 = File(stage1, SnapshotInstaller.JOURNAL_FILE_NAME)
        SnapshotInstaller.publish(
            tree = tree1,
            target = target1,
            old = old1,
            clean = true,
            protectedNames = emptySet(),
            isDirectory = { it.isDirectory },
            journalFile = journal1,
            previousDirectories = savedDirs1,
        )

        // First recovery attempt rolls back ALL moves (including replacements), then crashes in restoreDirectories
        // before ROLLED_BACK is appended to the journal.
        val deletedOnCrash = mutableListOf<String>()
        val crash = runCatching {
            SnapshotInstallJournalRecovery.recoverPendingJournalsForTarget(
                target = target1,
                excludeStage = exclude1,
                isValidStage = { it.isDirectory && it.name.startsWith(".databackup-") },
                exists = SnapshotInstaller::defaultExists,
                rename = { from, to -> check(from.renameTo(to)) { "Rename failed: $from -> $to" } },
                restoreDirectories = { _, _ -> error("simulated crash before ROLLED_BACK") },
                deleteStage = { path ->
                    deletedOnCrash.add(path)
                    File(path).deleteRecursively()
                },
            )
        }.exceptionOrNull()
        assertTrue(crash is IllegalStateException)
        assertTrue(deletedOnCrash.isEmpty())
        assertTrue(stage1.exists())
        assertEquals(SnapshotInstaller.JournalState.PUBLISHED, SnapshotInstaller.readJournalSummary(journal1).state)
        assertEquals("old-a", File(target1, "a.txt").readText())
        assertEquals("old-b", File(target1, "b.txt").readText())
        assertEquals("new-a", File(tree1, "a.txt").readText())
        assertEquals("new-b", File(tree1, "b.txt").readText())

        // Retry recovers cleanly, restores directory metadata, marks ROLLED_BACK, and deletes the stage directory.
        val restoredDirs1 = mutableListOf<Pair<String, SnapshotInstaller.DirectoryMetadata>>()
        val deletedOnRetry = mutableListOf<String>()
        SnapshotInstallJournalRecovery.recoverPendingJournalsForTarget(
            target = target1,
            excludeStage = exclude1,
            isValidStage = { it.isDirectory && it.name.startsWith(".databackup-") },
            exists = SnapshotInstaller::defaultExists,
            rename = { from, to -> check(from.renameTo(to)) { "Rename failed: $from -> $to" } },
            restoreDirectories = { stage, dirs -> dirs.forEach { restoredDirs1.add(stage to it) } },
            deleteStage = { path ->
                deletedOnRetry.add(path)
                File(path).deleteRecursively()
            },
        )
        assertEquals("old-a", File(target1, "a.txt").readText())
        assertEquals("old-b", File(target1, "b.txt").readText())
        assertEquals("keep-old", File(target1, "only-old.txt").readText())
        assertFalse(File(target1, "only-new.txt").exists())
        assertEquals(listOf(stage1.path to savedDirs1.first()), restoredDirs1)
        assertEquals(listOf(stage1.path), deletedOnRetry)
        assertFalse(stage1.exists())

        // 2. finishFromJournal(commit = false) after crash between move rollback completion and ROLLED_BACK
        val parent2 = temp.newFolder("parent-post-moves-finish")
        val target2 = File(parent2, "com.example.postmovesfinish").apply { mkdirs() }
        val (stage2, tree2, old2) = createStage(parent2, ".databackup-finish")
        File(target2, "x.txt").writeText("old-x")
        File(target2, "y.txt").writeText("old-y")
        File(tree2, "x.txt").writeText("new-x")
        File(tree2, "y.txt").writeText("new-y")
        val savedDirs2 = listOf(
            SnapshotInstaller.DirectoryMetadata(target2.path, 4096L, 1700000301L, 0x1c0, 1000, 1000),
        )
        val journal2 = File(stage2, SnapshotInstaller.JOURNAL_FILE_NAME)
        SnapshotInstaller.publish(
            tree = tree2,
            target = target2,
            old = old2,
            clean = true,
            protectedNames = emptySet(),
            isDirectory = { it.isDirectory },
            journalFile = journal2,
            previousDirectories = savedDirs2,
        )

        val finishCrash = runCatching {
            SnapshotInstallJournalRecovery.finishFromJournal(
                stage = stage2.path,
                commit = false,
                exists = SnapshotInstaller::defaultExists,
                rename = { from, to -> check(from.renameTo(to)) { "Rename failed: $from -> $to" } },
                restoreDirectories = { error("simulated crash before ROLLED_BACK") },
            )
        }.exceptionOrNull()
        assertTrue(finishCrash is IOException)
        assertEquals(SnapshotInstaller.JournalState.PUBLISHED, SnapshotInstaller.readJournalSummary(journal2).state)

        val restoredDirs2 = mutableListOf<SnapshotInstaller.DirectoryMetadata>()
        assertTrue(
            SnapshotInstallJournalRecovery.finishFromJournal(
                stage = stage2.path,
                commit = false,
                exists = SnapshotInstaller::defaultExists,
                rename = { from, to -> check(from.renameTo(to)) { "Rename failed: $from -> $to" } },
                restoreDirectories = { restoredDirs2.addAll(it) },
            )
        )
        assertEquals("old-x", File(target2, "x.txt").readText())
        assertEquals("old-y", File(target2, "y.txt").readText())
        assertEquals("new-x", File(tree2, "x.txt").readText())
        assertEquals("new-y", File(tree2, "y.txt").readText())
        assertEquals(savedDirs2, restoredDirs2)
        assertEquals(SnapshotInstaller.JournalState.ROLLED_BACK, SnapshotInstaller.readJournalSummary(journal2).state)
    }
}
