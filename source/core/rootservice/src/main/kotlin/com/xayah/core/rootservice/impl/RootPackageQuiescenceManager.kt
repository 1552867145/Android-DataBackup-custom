package com.xayah.core.rootservice.impl

import android.app.ActivityManager
import android.os.IBinder
import android.system.ErrnoException
import android.system.Os
import android.system.OsConstants
import android.util.Log
import com.xayah.core.util.BackupProcessIdentity
import com.xayah.core.util.PackageBackupQuiescence
import com.xayah.core.util.PackageBackupQuiescenceReport
import java.io.File
import java.io.IOException
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledFuture
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/** Root-owned polling has no enabled/suspended package state to leave behind on process death. */
internal class RootPackageQuiescenceManager(
    private val selfPackage: String,
    private val packageUid: (String, Int) -> Int,
    private val packagesForUid: (Int) -> Array<String>?,
    private val runningProcesses: () -> List<ActivityManager.RunningAppProcessInfo>?,
    private val forceStop: (String, Int) -> Unit,
) {
    private data class Session(
        val packageName: String, val userId: Int, val owner: IBinder,
        val guard: PackageBackupQuiescence, val death: IBinder.DeathRecipient,
        var task: ScheduledFuture<*>? = null,
    )
    private val sessions = ConcurrentHashMap<String, Session>()
    private val watchdogThreadId = AtomicInteger(1)
    private val executor = Executors.newScheduledThreadPool(4) { task ->
        Thread(task, "PackageBackupWatchdog-${watchdogThreadId.getAndIncrement()}").apply { isDaemon = true }
    }

    private fun identity(pid: Int, packageMap: Map<Int, Set<String>>, userIdFilter: Int? = null): BackupProcessIdentity? {
        val base = File("/proc/$pid")
        try {
            val status = File(base, "status").readText()
            val uid = status.lineSequence().firstOrNull { it.startsWith("Uid:") }
                ?.substringAfter(':')?.trim()?.split(Regex("\\s+"))?.firstOrNull()?.toIntOrNull()
                ?: throw IOException("Cannot parse process UID: pid=$pid")
            if (userIdFilter != null && uid / 100000 != userIdFilter) return null
            val name = File(base, "cmdline").readBytes().takeWhile { it != 0.toByte() }.toByteArray().toString(Charsets.UTF_8)
            val stat = File(base, "stat").readText()
            val tail = stat.substringAfterLast(')').trim().split(Regex("\\s+"))
            val start = tail.getOrNull(19)?.toLongOrNull() ?: throw IOException("Cannot parse process startTime: pid=$pid")
            return BackupProcessIdentity(pid, uid, name, start, packageMap[pid].orEmpty())
        } catch (failure: IOException) {
            if (!base.exists()) return null // Normal process exit during /proc traversal.
            throw IOException("Incomplete process evidence: pid=$pid", failure)
        }
    }

    private fun processList(userId: Int, requirePackageEvidence: Boolean): List<BackupProcessIdentity> {
        val dirs = File("/proc").listFiles() ?: throw IOException("Cannot list /proc for backup stop verification")
        val reported = runningProcesses()
        if (requirePackageEvidence && reported == null) throw IOException("Cannot read shared-UID package process evidence: user=$userId")
        val associated = reported.orEmpty().associate { it.pid to it.pkgList.orEmpty().toSet() }
        return dirs.mapNotNull { dir -> dir.name.toIntOrNull()?.let { identity(it, associated, userId) } }
    }

    @Synchronized fun start(packageName: String, userId: Int, owner: IBinder): PackageBackupQuiescenceReport {
        require(packageName != selfPackage) { "Cannot stop the active backup application: package=$packageName user=$userId" }
        check(owner.isBinderAlive) { "Backup guard owner is already dead" }
        require(sessions.values.none { it.packageName == packageName && it.userId == userId }) {
            "Backup stop guard already active: package=$packageName user=$userId"
        }
        val uid = packageUid(packageName, userId)
        val packages = packagesForUid(uid)?.toSet() ?: throw IOException("Cannot resolve UID ownership: package=$packageName user=$userId uid=$uid")
        require(packageName in packages) { "UID ownership mismatch: package=$packageName user=$userId uid=$uid packages=$packages" }
        val exclusive = uid % 100000 >= 10000 && packages == setOf(packageName)
        val token = UUID.randomUUID().toString()
        val control = object : PackageBackupQuiescence.ProcessControl {
            override fun processes() = processList(userId, requirePackageEvidence = !exclusive)
            override fun forceStop(packageName: String, userId: Int) = this@RootPackageQuiescenceManager.forceStop(packageName, userId)
            override fun pause() = Thread.sleep(100)
            override fun kill(expected: BackupProcessIdentity): Boolean {
                val actual = identity(expected.pid, emptyMap()) ?: return false
                if (actual.uid != expected.uid || actual.startTime != expected.startTime || actual.name != expected.name) {
                    Log.i("SnapshotRoot", "Backup kill skipped reused PID: expected=$expected actual=$actual")
                    return false
                }
                try { Os.kill(expected.pid, OsConstants.SIGKILL) } catch (failure: ErrnoException) {
                    if (failure.errno == OsConstants.ESRCH) return false
                    throw IOException("Backup process kill failed: package=$packageName user=$userId pid=${expected.pid} uid=${expected.uid}", failure)
                }
                return true
            }
        }
        val guard = PackageBackupQuiescence(token, packageName, userId, uid, exclusive, control) {
            Log.i("SnapshotRoot", "Backup quiescence: $it")
        }
        val death = IBinder.DeathRecipient { finish(token) }
        val session = Session(packageName, userId, owner, guard, death)
        sessions[token] = session
        try {
            owner.linkToDeath(death, 0)
            val report = guard.begin()
            synchronized(session) {
                check(owner.isBinderAlive && sessions[token] === session) { "Backup guard owner died during stop verification" }
                session.task = executor.scheduleWithFixedDelay({
                    if (!owner.isBinderAlive || guard.isLeaseExpired()) {
                        Log.w("SnapshotRoot", "Backup watchdog lease expired or owner dead: package=$packageName user=$userId")
                        finish(token)
                        return@scheduleWithFixedDelay
                    }
                    try { guard.verify(renewLease = false) } catch (failure: Throwable) {
                        synchronized(session) { session.task?.cancel(false) }
                        if (sessions[token] === session) Log.e("SnapshotRoot", "Backup watchdog failed: package=$packageName user=$userId", failure)
                    }
                }, 100, 100, TimeUnit.MILLISECONDS)
            }
            return report
        } catch (failure: Throwable) {
            finish(token)
            Log.e("SnapshotRoot", "Backup stop verification failed: package=$packageName user=$userId uid=$uid", failure)
            throw failure
        }
    }

    fun assert(packageName: String, userId: Int): PackageBackupQuiescenceReport? =
        sessions.values.firstOrNull { it.packageName == packageName && it.userId == userId }?.guard?.verify(renewLease = true)

    fun assertAll() { sessions.values.forEach { it.guard.verify(renewLease = true) } }

    fun restartCounts(): Map<String, Int> =
        sessions.entries.associate { (token, session) -> token to session.guard.restartedCount() }

    fun assertAllNoRestartSince(baseline: Map<String, Int>) {
        sessions.entries.forEach { (token, session) ->
            session.guard.verifyNoRestartSince(baseline[token] ?: 0)
        }
    }

    fun finish(token: String): PackageBackupQuiescenceReport? {
        val session = sessions.remove(token) ?: return null
        return synchronized(session) {
            session.task?.cancel(false)
            val report = session.guard.stop()
            runCatching { session.owner.unlinkToDeath(session.death, 0) }
            report
        }
    }
}
