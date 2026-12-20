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

    private fun setupStageAndTarget(): Triple<File, File, File> {
        val parent = temp.newFolder("parent")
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
        assertEquals(2, data.moves.size)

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
}
