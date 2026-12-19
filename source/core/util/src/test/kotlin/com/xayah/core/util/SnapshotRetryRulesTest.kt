package com.xayah.core.util

import org.junit.Assert.*
import org.junit.Test

class SnapshotRetryRulesTest {
    @Test fun changedDbIniRehashesOnlyItsExistingFamily() {
        val family = listOf("MicroMsg/scope/AppBrandComm.db", "MicroMsg/scope/AppBrandComm.db.ini",
            "MicroMsg/scope/AppBrandComm.db-wal", "MicroMsg/scope/AppBrandComm.db-shm",
            "MicroMsg/scope/AppBrandComm.db-journal", "MicroMsg/scope/AppBrandComm.db.ini-wal")
        val unrelated = listOf("MicroMsg/scope/Other.db", "MicroMsg/another/AppBrandComm.db-wal", ".vfs/fs.bin",
            "MicroMsg/scope/AppBrandComm.db-extra", "MicroMsg/scope/AppBrandComm.db/subdir/file")
        assertEquals(family.toSet(), SnapshotRetryRules.expandChangedPaths(listOf(family[1]), family + unrelated))
        assertEquals(family.toSet(), SnapshotRetryRules.expandChangedPaths(listOf(family[2]), family + unrelated))
    }

    @Test fun ordinaryChangedFileDoesNotForceItsDirectoryOrUnrelatedObjects() {
        val known = listOf(".vfs/fs.bin", ".vfs/other.bin", "huge/52G", "db/main.db")
        assertEquals(setOf(".vfs/fs.bin"), SnapshotRetryRules.expandChangedPaths(listOf(".vfs/fs.bin"), known))
    }

    @Test fun extensionlessDatabaseAndIniBaseStillIncludeExistingSidecars() {
        val known = listOf("db/main", "db/main.ini", "db/main-wal", "db/main-shm", "db/unrelated")
        assertEquals(known.dropLast(1).toSet(), SnapshotRetryRules.expandChangedPaths(listOf("db/main"), known))
        assertEquals(known.dropLast(1).toSet(), SnapshotRetryRules.expandChangedPaths(listOf("db/main.ini"), known))
    }

    @Test fun deletedChangedPathsStayInReportAndUnsafePathsAreFatal() {
        assertEquals(setOf("removed.db", "removed.db-wal"),
            SnapshotRetryRules.expandChangedPaths(listOf("removed.db"), listOf("removed.db-wal")))
        assertTrue(runCatching { SnapshotRetryRules.expandChangedPaths(listOf("../outside"), emptyList()) }.isFailure)
    }

    @Test fun largeKnownTreeIsConsumedOnceAndNoChangesDoNotReadIt() {
        var visits = 0
        val known = sequence {
            repeat(50000) { visits++; yield("unrelated/file-$it") }
            visits++; yield("db/main.db")
            visits++; yield("db/main.db-wal")
        }.asIterable()
        assertTrue(SnapshotRetryRules.expandChangedPaths(emptyList(), known).isEmpty())
        assertEquals(0, visits)
        assertEquals(setOf("db/main.db", "db/main.db-wal"),
            SnapshotRetryRules.expandChangedPaths(listOf("db/main.db-wal"), known))
        assertEquals(50002, visits)
    }
}
