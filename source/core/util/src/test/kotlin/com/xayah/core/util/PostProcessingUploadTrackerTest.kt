package com.xayah.core.util

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger

class PostProcessingUploadTrackerTest {

    @Test
    fun m4SuppressesAuxUploadsOnFailedTaskUnchangedBackupAndIdenticalRemoteHash() {
        val dir = Files.createTempDirectory("m4-aux").toFile().apply { deleteOnExit() }
        val tracker = PostProcessingUploadTracker(File(dir, PostProcessingUploadTracker.STATE_FILE_NAME))
        val apk = File(dir, "DataBackup.apk").apply { writeText("apk-v1-binary-bytes") }
        val probeCount = AtomicInteger(0)

        // 1) Completely failed backup task (0 success, 1 failure) -> skip with 0 remote probes!
        val failedDecision = tracker.evaluate(
            localFile = apk,
            cloudName = "dav",
            remotePath = "/backup",
            remoteDir = "/backup",
            taskSuccessCount = 0,
            taskFailureCount = 1,
            taskHadAnyMutation = false,
            remoteSizeProbe = { probeCount.incrementAndGet(); apk.length() },
        )
        assertFalse(failedDecision.shouldUpload)
        assertEquals(0, probeCount.get())

        // 2) First successful backup -> uploads and records SHA-256
        val firstDecision = tracker.evaluate(
            localFile = apk,
            cloudName = "dav",
            remotePath = "/backup",
            remoteDir = "/backup",
            taskSuccessCount = 1,
            taskFailureCount = 0,
            taskHadAnyMutation = true,
            remoteSizeProbe = { probeCount.incrementAndGet(); null },
        )
        assertTrue(firstDecision.shouldUpload)
        tracker.recordUploaded("dav", "/backup", "/backup", apk.name, firstDecision.sha256!!, firstDecision.size)

        // 3) Next run where all packages were unchanged -> skips with 0 remote probes!
        probeCount.set(0)
        val unchangedDecision = tracker.evaluate(
            localFile = apk,
            cloudName = "dav",
            remotePath = "/backup",
            remoteDir = "/backup",
            taskSuccessCount = 1,
            taskFailureCount = 0,
            taskHadAnyMutation = false,
            remoteSizeProbe = { probeCount.incrementAndGet(); apk.length() },
        )
        assertFalse(unchangedDecision.shouldUpload)
        assertEquals(0, probeCount.get())

        // 4) Run where a package changed, apk unchanged, remote size still matches -> skips upload!
        probeCount.set(0)
        val mutatedButSameApk = tracker.evaluate(
            localFile = apk,
            cloudName = "dav",
            remotePath = "/backup",
            remoteDir = "/backup",
            taskSuccessCount = 1,
            taskFailureCount = 0,
            taskHadAnyMutation = true,
            remoteSizeProbe = { probeCount.incrementAndGet(); apk.length() },
        )
        assertFalse(mutatedButSameApk.shouldUpload)
        assertEquals(1, probeCount.get())

        // 5) Remote file manually deleted -> auto-heals and re-uploads!
        val remoteMissing = tracker.evaluate(
            localFile = apk,
            cloudName = "dav",
            remotePath = "/backup",
            remoteDir = "/backup",
            taskSuccessCount = 1,
            taskFailureCount = 0,
            taskHadAnyMutation = true,
            remoteSizeProbe = { null },
        )
        assertTrue(remoteMissing.shouldUpload)

        // 6) Local APK content changed (upgraded version) -> re-uploads!
        apk.writeText("apk-v2-upgraded-binary-bytes")
        val contentChanged = tracker.evaluate(
            localFile = apk,
            cloudName = "dav",
            remotePath = "/backup",
            remoteDir = "/backup",
            taskSuccessCount = 1,
            taskFailureCount = 0,
            taskHadAnyMutation = false,
            remoteSizeProbe = { apk.length() },
        )
        assertTrue(contentChanged.shouldUpload)
    }
}
