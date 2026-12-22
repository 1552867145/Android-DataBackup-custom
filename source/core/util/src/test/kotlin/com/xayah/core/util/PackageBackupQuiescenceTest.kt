package com.xayah.core.util

import java.io.IOException
import org.junit.Assert.*
import org.junit.Test

class PackageBackupQuiescenceTest {
    private val cloneUid = 99910274
    private val main = BackupProcessIdentity(10, 10274, "com.tencent.mm", 1)
    private val clone = BackupProcessIdentity(20, cloneUid, "com.tencent.mm", 2)
    private class Control(var live: List<BackupProcessIdentity>) : PackageBackupQuiescence.ProcessControl {
        val stops = mutableListOf<Pair<String, Int>>()
        val kills = mutableListOf<BackupProcessIdentity>()
        var afterStop: (() -> Unit)? = null
        var afterPause: (() -> Unit)? = null
        var failRead = false
        var permitKill = true
        override fun processes(): List<BackupProcessIdentity> {
            if (failRead) throw IOException("Cannot enumerate target process UID")
            return live.toList()
        }
        override fun forceStop(packageName: String, userId: Int) {
            stops += packageName to userId
            afterStop?.invoke()
        }
        override fun kill(expected: BackupProcessIdentity): Boolean {
            if (!permitKill) return false
            // The adapter rereads full identity; an unrelated process reusing a PID is preserved.
            if (live.none { it.pid == expected.pid && it.uid == expected.uid && it.startTime == expected.startTime && it.name == expected.name }) return false
            kills += expected
            live = live.filterNot { it == expected }
            return true
        }
        override fun pause() { afterPause?.invoke() }
    }
    private fun guard(control: Control, exclusive: Boolean = true, uid: Int = cloneUid) =
        PackageBackupQuiescence("test-token", "com.tencent.mm", 999, uid, exclusive, control)

    @Test fun stoppingClonePreservesMainUserAndKillsEarlyUnnamedUidProcess() {
        val early = BackupProcessIdentity(21, cloneUid, "zygote64", 3)
        val isolated = BackupProcessIdentity(22, 99999001, "com.tencent.mm:isolated", 4)
        val other = BackupProcessIdentity(23, 99910300, "another.app", 5)
        val control = Control(listOf(main, clone, early, isolated, other))
        val report = guard(control).begin()
        assertEquals(listOf(main, other), control.live)
        assertEquals(setOf(20, 21, 22), control.kills.map { it.pid }.toSet())
        assertTrue(control.stops.all { it == ("com.tencent.mm" to 999) })
        assertEquals(3, report.killedProcesses)
        assertEquals("ACTIVE", report.state)
        assertTrue(report.remaining.isEmpty())
    }

    @Test fun sharedUidSelectsOnlyPackageNamesAndRefusesSharedHost() {
        val unrelated = BackupProcessIdentity(30, cloneUid, "another.app", 6, setOf("another.app"))
        val control = Control(listOf(clone, unrelated))
        guard(control, exclusive = false).begin()
        assertEquals(listOf(unrelated), control.live)
        val sharedHost = clone.copy(packages = setOf("com.tencent.mm", "another.app"))
        val refused = Control(listOf(sharedHost, unrelated))
        val error = runCatching { guard(refused, exclusive = false).begin() }.exceptionOrNull()
        assertTrue(error?.message.orEmpty().contains("Refusing shared host process"))
        assertTrue(refused.stops.isEmpty())
        assertTrue(refused.kills.isEmpty())
    }

    @Test fun systemUidDoesNotSelectUnrelatedSystemProcesses() {
        val own = clone.copy(uid = 99901000)
        val system = BackupProcessIdentity(31, 99901000, "system.service", 7)
        val control = Control(listOf(own, system, main))
        guard(control, exclusive = false, uid = 99901000).begin()
        assertEquals(listOf(system, main), control.live)
    }

    @Test fun watchdogKillsRestartAndCountsDistinctIdentities() {
        val control = Control(emptyList())
        val guard = guard(control)
        guard.begin()
        control.live = listOf(clone)
        control.permitKill = false
        var pauses = 0
        control.afterPause = { if (++pauses == 2) control.permitKill = true }
        val report = guard.verify()
        assertEquals(1, report.restartedProcesses)
        assertEquals(1, report.killedProcesses)
        assertTrue(control.live.isEmpty())
    }

    @Test fun pidReuseBetweenObservationAndKillPreservesUnrelatedProcess() {
        val reused = clone.copy(uid = 99910300, name = "another.app", startTime = 99)
        val control = Control(listOf(clone))
        control.afterStop = { control.live = listOf(reused) }
        val report = guard(control).begin()
        assertEquals(listOf(reused), control.live)
        assertTrue(control.kills.isEmpty())
        assertTrue(report.remaining.isEmpty())
    }

    @Test fun persistentProcessAndUnreadableEvidenceFailClosedWithStack() {
        val persistent = Control(listOf(clone)).also { it.permitKill = false }
        val guard = guard(persistent)
        assertTrue(runCatching { guard.begin() }.exceptionOrNull()?.message.orEmpty().contains("Processes remain"))
        assertEquals("FAILED", guard.report().state)
        assertTrue(guard.report().reason.orEmpty().contains("PackageBackupQuiescence"))
        val unreadable = Control(emptyList()).also { it.failRead = true }
        assertTrue(runCatching { guard(unreadable).begin() }.exceptionOrNull() is IOException)
        assertTrue(unreadable.stops.isEmpty())
    }

    @Test fun stoppedGuardNeverKillsLaterRestart() {
        val control = Control(emptyList())
        val guard = guard(control)
        guard.begin()
        assertEquals("STOPPED", guard.stop().state)
        control.live = listOf(clone)
        assertTrue(runCatching { guard.verify() }.isFailure)
        assertEquals(listOf(clone), control.live)
        assertTrue(control.kills.isEmpty())
    }

    @Test fun verifyNoRestartSinceFailsScanOnRestartAndKeepsGuardActiveForRetry() {
        val control = Control(emptyList())
        val guard = guard(control)
        guard.begin()
        val baseline1 = guard.restartedCount()
        assertEquals(0, baseline1)

        // Simulate app restart caught by background watchdog mid-scan
        val restarted1 = BackupProcessIdentity(301, cloneUid, "com.tencent.mm", 3000L)
        control.live = listOf(restarted1)
        guard.verify()
        assertEquals(1, guard.restartedCount())

        // End-of-scan check must invalidate the scan
        val ex1 = runCatching { guard.verifyNoRestartSince(baseline1) }.exceptionOrNull()
        assertTrue(ex1 is IllegalStateException)
        assertTrue(PackageBackupQuiescence.isRestartedError(ex1?.message))
        assertEquals("ACTIVE", guard.report().state)

        // Simulate app restart caught directly by verifyNoRestartSince
        val baseline2 = guard.restartedCount()
        val restarted2 = BackupProcessIdentity(302, cloneUid, "com.tencent.mm", 4000L)
        control.live = listOf(restarted2)
        val ex2 = runCatching { guard.verifyNoRestartSince(baseline2) }.exceptionOrNull()
        assertTrue(ex2 is IllegalStateException)
        assertTrue(PackageBackupQuiescence.isRestartedError(ex2?.message))
        assertEquals("ACTIVE", guard.report().state)

        // Clean retry scan succeeds with updated baseline
        val baseline3 = guard.restartedCount()
        assertEquals(2, baseline3)
        val okReport = guard.verifyNoRestartSince(baseline3)
        assertEquals("ACTIVE", okReport.state)
        assertEquals(2, okReport.restartedProcesses)
    }

    @Test
    fun `lease expires after TTL without client renewal and extends on renewal`() {
        var now = 1_000L
        val control = Control(emptyList())
        val guard = PackageBackupQuiescence(
            token = "lease-test",
            packageName = "com.tencent.mm",
            userId = 0,
            uid = 10123,
            exclusiveUid = true,
            control = control,
            leaseTtlMs = 5_000L,
            clockMs = { now },
        )
        guard.begin()
        assertFalse(guard.isLeaseExpired())

        // Watchdog verify(renewLease = false) does not extend lease
        now = 5_500L
        guard.verify(renewLease = false)
        assertFalse(guard.isLeaseExpired())

        now = 6_500L
        assertTrue(guard.isLeaseExpired())

        // Explicit client activity renews lease
        guard.verify(renewLease = true)
        assertFalse(guard.isLeaseExpired())

        now = 11_000L
        assertFalse(guard.isLeaseExpired())

        now = 12_000L
        assertTrue(guard.isLeaseExpired())
    }

    @Test
    fun `lease expiry handles negative monotonic clock values safely`() {
        var now = -50_000L
        val control = Control(emptyList())
        val guard = PackageBackupQuiescence(
            token = "lease-neg-test",
            packageName = "com.tencent.mm",
            userId = 0,
            uid = 10123,
            exclusiveUid = true,
            control = control,
            leaseTtlMs = 5_000L,
            clockMs = { now },
        )
        guard.begin()
        assertFalse(guard.isLeaseExpired())
        now = -45_001L
        assertFalse(guard.isLeaseExpired())
        now = -44_999L
        assertTrue(guard.isLeaseExpired())
        guard.renewLease()
        assertFalse(guard.isLeaseExpired())
    }
}
