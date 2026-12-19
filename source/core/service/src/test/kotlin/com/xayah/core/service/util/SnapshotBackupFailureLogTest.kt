package com.xayah.core.service.util

import org.junit.Assert.assertTrue
import org.junit.Test

class SnapshotBackupFailureLogTest {
    @Test fun includesOperationContextAndCompleteCauseStack() {
        val cause = IllegalArgumentException("Invalid SYMLINK path=files/absolute target=/data/app/base.apk")
        cause.stackTrace = arrayOf(StackTraceElement("PackageSnapshotPlan", "validateTree", "PackagesSnapshotRules.kt", 101))
        val error = IllegalStateException("Snapshot tree rejected", cause)
        error.stackTrace = arrayOf(StackTraceElement("PackagesSnapshotBackupUtil", "backup", "PackagesSnapshotBackupUtil.kt", 210))

        val log = snapshotBackupFailureLog(
            "com.tencent.mm", 999, "user", "snapshot-test", "plan-v1-tree",
            "/data/user/999/com.tencent.mm", error,
        )

        assertTrue(log.contains("package=com.tencent.mm user=999 type=user snapshot=snapshot-test"))
        assertTrue(log.contains("stage=plan-v1-tree source=/data/user/999/com.tencent.mm"))
        assertTrue(log.contains("java.lang.IllegalStateException: Snapshot tree rejected"))
        assertTrue(log.contains("PackagesSnapshotBackupUtil.backup(PackagesSnapshotBackupUtil.kt:210)"))
        assertTrue(log.contains("Caused by: java.lang.IllegalArgumentException: Invalid SYMLINK path=files/absolute target=/data/app/base.apk"))
        assertTrue(log.contains("PackageSnapshotPlan.validateTree(PackagesSnapshotRules.kt:101)"))
    }
}
