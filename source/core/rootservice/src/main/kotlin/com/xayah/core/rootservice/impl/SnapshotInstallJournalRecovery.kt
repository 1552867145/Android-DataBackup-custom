package com.xayah.core.rootservice.impl

import com.xayah.core.util.SnapshotInstaller
import java.io.File
import java.io.IOException

/**
 * Bounded-memory WAL recovery helpers for [RemoteRootServiceImpl].
 * Kept free of Android framework dependencies so recovery flows can be unit-tested on JVM.
 */
internal object SnapshotInstallJournalRecovery {
    fun recoverPendingJournalsForTarget(
        target: File,
        excludeStage: File,
        isValidStage: (File) -> Boolean,
        exists: (File) -> Boolean,
        rename: (File, File) -> Unit,
        restoreDirectories: (stage: String, dirs: List<SnapshotInstaller.DirectoryMetadata>) -> Unit,
        deleteStage: (String) -> Boolean,
        onWarn: (String) -> Unit = {},
        onError: (String, Throwable) -> Unit = { _, _ -> },
    ) {
        val parent = target.parentFile ?: return
        val candidates = parent.listFiles() ?: return
        val targetPath = target.path
        val targetCanonical = target.canonicalPath
        val excludeCanonical = excludeStage.canonicalPath
        for (candidate in candidates) {
            if (!isValidStage(candidate)) continue
            if (candidate.canonicalPath == excludeCanonical) continue
            val journalFile = File(candidate, SnapshotInstaller.JOURNAL_FILE_NAME)
            if (!journalFile.isFile) continue
            val header = try {
                SnapshotInstaller.readJournalHeader(journalFile)
            } catch (failure: Throwable) {
                onError("Corrupt snapshot journal left intact for diagnosis: ${journalFile.path}", failure)
                throw IOException("Corrupt snapshot journal blocks restore: ${journalFile.path}", failure)
            }
            if (header.target != targetPath && header.target != targetCanonical) continue
            val summary = try {
                SnapshotInstaller.readJournalSummary(journalFile)
            } catch (failure: Throwable) {
                onError("Corrupt snapshot journal left intact for diagnosis: ${journalFile.path}", failure)
                throw IOException("Corrupt snapshot journal blocks restore: ${journalFile.path}", failure)
            }
            if (summary.state == SnapshotInstaller.JournalState.PUBLISHING ||
                summary.state == SnapshotInstaller.JournalState.PUBLISHED
            ) {
                onWarn("Recovering unfinished snapshot journal (${summary.state}) for $targetPath from ${candidate.path}")
                SnapshotInstaller.rollbackFromJournal(
                    journalFile = journalFile,
                    exists = exists,
                    rename = rename,
                    restoreDirectories = { dirs -> restoreDirectories(candidate.path, dirs) },
                    summary = summary,
                )
            }
            deleteStage(candidate.path)
        }
    }

    fun finishFromJournal(
        stage: String,
        commit: Boolean,
        exists: (File) -> Boolean,
        rename: (File, File) -> Unit,
        restoreDirectories: (List<SnapshotInstaller.DirectoryMetadata>) -> Unit,
        onError: (String, Throwable) -> Unit = { _, _ -> },
    ): Boolean {
        val journalFile = File(stage, SnapshotInstaller.JOURNAL_FILE_NAME)
        if (!journalFile.isFile) return false
        val summary = SnapshotInstaller.readJournalSummary(journalFile)
        return if (commit) {
            when (summary.state) {
                SnapshotInstaller.JournalState.PUBLISHED -> {
                    SnapshotInstaller.appendJournalState(journalFile, SnapshotInstaller.JournalState.COMMITTED)
                    true
                }
                SnapshotInstaller.JournalState.COMMITTED -> true
                SnapshotInstaller.JournalState.PUBLISHING,
                SnapshotInstaller.JournalState.ROLLED_BACK -> false
            }
        } else {
            when (summary.state) {
                SnapshotInstaller.JournalState.ROLLED_BACK -> true
                SnapshotInstaller.JournalState.COMMITTED -> false
                SnapshotInstaller.JournalState.PUBLISHING,
                SnapshotInstaller.JournalState.PUBLISHED -> {
                    try {
                        SnapshotInstaller.rollbackFromJournal(
                            journalFile = journalFile,
                            exists = exists,
                            rename = rename,
                            restoreDirectories = restoreDirectories,
                            summary = summary,
                        )
                        true
                    } catch (failure: Throwable) {
                        onError("Snapshot journal rollback incomplete; originals retained: stage=$stage", failure)
                        throw IOException("Snapshot rollback incomplete; originals retained: stage=$stage", failure)
                    }
                }
            }
        }
    }
}
