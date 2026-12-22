package com.xayah.core.util

/** A process identity includes startTime, so a reused PID is never a valid kill target. */
data class BackupProcessIdentity(
    val pid: Int, val uid: Int, val name: String, val startTime: Long,
    val packages: Set<String> = emptySet(),
)

data class PackageBackupQuiescenceReport(
    val token: String, val packageName: String, val userId: Int, val uid: Int,
    val exclusiveUid: Boolean, val state: String,
    val before: List<BackupProcessIdentity>, val remaining: List<BackupProcessIdentity>,
    val restartedProcesses: Int, val killedProcesses: Int, val checks: Int,
    val reason: String?, val events: List<String>,
)

/** Platform-independent selection and stop verification; the Root adapter supplies /proc and SIGKILL. */
class PackageBackupQuiescence(
    private val token: String, val packageName: String, val userId: Int, val uid: Int,
    private val exclusiveUid: Boolean, private val control: ProcessControl,
    private val leaseTtlMs: Long = DEFAULT_LEASE_TTL_MS,
    private val clockMs: () -> Long = { System.nanoTime() / 1_000_000L },
    private val event: (String) -> Unit = {},
) {
    interface ProcessControl {
        fun processes(): List<BackupProcessIdentity>
        fun forceStop(packageName: String, userId: Int)
        fun kill(expected: BackupProcessIdentity): Boolean
        fun pause()
    }

    @Volatile private var active = true
    @Volatile private var lastLeaseRenewMs: Long = clockMs()
    private var failure: String? = null
    private var before = emptyList<BackupProcessIdentity>()
    private var remaining = emptyList<BackupProcessIdentity>()
    private var restarted = 0
    private var killed = 0
    private var checks = 0
    private val events = mutableListOf<String>()
    private val restartedIdentities = mutableSetOf<Pair<Int, Long>>()
    private val killedIdentities = mutableSetOf<Pair<Int, Long>>()
    private var originalIdentities = emptySet<Pair<Int, Long>>()

    init {
        require(packageName.matches(Regex("[a-zA-Z0-9_]+(?:[.][a-zA-Z0-9_]+)+"))) { "Invalid quiescence package: $packageName" }
        require(userId >= 0 && uid >= 0 && uid / 100000 == userId) { "Quiescence UID/user mismatch: package=$packageName user=$userId uid=$uid" }
        require(!exclusiveUid || uid % 100000 >= 10000) { "System/shared UID cannot be exclusive: package=$packageName uid=$uid" }
    }

    private fun belongs(process: BackupProcessIdentity): Boolean {
        if (process.uid / 100000 != userId) return false
        val named = process.name == packageName || process.name.startsWith("$packageName:")
        val associated = packageName in process.packages
        if (associated && process.packages.any { it != packageName } && (!exclusiveUid || process.uid != uid)) {
            error("Refusing shared host process: package=$packageName user=$userId pid=${process.pid} uid=${process.uid} name=${process.name} packages=${process.packages}")
        }
        if (process.uid == uid) return if (exclusiveUid) true else named || associated
        // An isolated process must have this user's UID and an exact name/package association.
        return process.uid % 100000 >= 90000 && (named || associated)
    }

    private fun record(message: String) {
        val text = "package=$packageName user=$userId uid=$uid $message"
        if (events.size < 40) events += text
        event(text)
    }

    private fun current(): List<BackupProcessIdentity> {
        checks++
        return control.processes().filter(::belongs).sortedBy { it.pid }.also { remaining = it }
    }

    private fun settle(initial: Boolean) {
        var emptyChecks = 0
        repeat(30) {
            check(active) { "Quiescence guard closed: package=$packageName user=$userId" }
            val processes = current()
            if (processes.isEmpty()) {
                emptyChecks++
                if (emptyChecks >= 2) return
            } else {
                emptyChecks = 0
                val newProcesses = processes.filter { !initial || (it.pid to it.startTime) !in originalIdentities }
                newProcesses.forEach { restartedIdentities += it.pid to it.startTime }
                restarted = restartedIdentities.size
                record("${if (initial) "stop" else "restart"} observed=${processes.map { "${it.pid}:${it.uid}:${it.name}@${it.startTime}" }} restarted=${newProcesses.map { "${it.pid}@${it.startTime}" }}")
                check(active) { "Quiescence guard closed before stopping: package=$packageName user=$userId" }
                control.forceStop(packageName, userId)
                for (process in processes) {
                    check(active) { "Quiescence guard closed before killing: package=$packageName user=$userId pid=${process.pid}" }
                    if (control.kill(process)) {
                        killedIdentities += process.pid to process.startTime
                        killed = killedIdentities.size
                    }
                }
            }
            control.pause()
        }
        error("Processes remain after stop verification: package=$packageName user=$userId uid=$uid remaining=$remaining")
    }

    @Synchronized fun begin(): PackageBackupQuiescenceReport = attempt {
        lastLeaseRenewMs = clockMs()
        before = current()
        originalIdentities = before.map { it.pid to it.startTime }.toSet()
        record("begin exclusiveUid=$exclusiveUid before=${before.map { "${it.pid}:${it.uid}:${it.name}@${it.startTime}" }}")
        control.forceStop(packageName, userId)
        settle(initial = true)
        record("verified remaining=0 checks=$checks")
        report()
    }

    fun renewLease() {
        lastLeaseRenewMs = clockMs()
    }

    fun isLeaseExpired(): Boolean =
        leaseTtlMs > 0L && (clockMs() - lastLeaseRenewMs) > leaseTtlMs

    @Synchronized fun verify(renewLease: Boolean = false): PackageBackupQuiescenceReport = attempt {
        check(active) { "Quiescence guard closed: package=$packageName user=$userId" }
        if (renewLease) lastLeaseRenewMs = clockMs()
        settle(initial = false)
        report()
    }

    @Synchronized fun restartedCount(): Int = restarted

    /**
     * Verifies quiescence and fails the current scan window if any target process restarted
     * since [baseline] (whether caught by the background watchdog or by this check).
     * Leaves the guard ACTIVE so the caller can safely retry the scan.
     */
    @Synchronized fun verifyNoRestartSince(baseline: Int): PackageBackupQuiescenceReport {
        val currentReport = verify(renewLease = true)
        if (currentReport.restartedProcesses > baseline) {
            record("scan invalidated by restart before=$baseline after=${currentReport.restartedProcesses}")
            throw IllegalStateException(
                "$RESTARTED_ERROR_MARKER: package=$packageName user=$userId uid=$uid " +
                    "before=$baseline after=${currentReport.restartedProcesses}"
            )
        }
        return currentReport
    }

    companion object {
        const val RESTARTED_ERROR_MARKER = "SNAPSHOT_QUIESCENCE_RESTARTED"
        const val DEFAULT_LEASE_TTL_MS: Long = 30L * 60L * 1000L

        fun isRestartedError(error: String?): Boolean =
            error != null && RESTARTED_ERROR_MARKER in error
    }

    @Synchronized private fun <T> attempt(block: () -> T): T {
        check(failure == null) { "Quiescence failed: $failure" }
        return try { block() } catch (error: Throwable) {
            if (active) {
                failure = error.stackTraceToString()
                record("failed reason=$failure")
            }
            throw error
        }
    }

    @Synchronized fun report() = PackageBackupQuiescenceReport(token, packageName, userId, uid, exclusiveUid,
        if (failure != null) "FAILED" else if (active) "ACTIVE" else "STOPPED", before, remaining,
        restarted, killed, checks, failure, events.toList())

    fun stop(): PackageBackupQuiescenceReport {
        active = false
        return synchronized(this) {
            record("watchdog stopped; package is not automatically launched")
            report()
        }
    }
}
