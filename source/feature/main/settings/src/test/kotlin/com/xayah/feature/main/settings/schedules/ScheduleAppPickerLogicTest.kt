package com.xayah.feature.main.settings.schedules

import android.content.pm.ApplicationInfo
import com.xayah.core.model.OpType
import com.xayah.core.model.SchedulePackageSelector
import com.xayah.core.model.UserInfo
import com.xayah.core.model.database.PackageDataStates
import com.xayah.core.model.database.PackageDataStats
import com.xayah.core.model.database.PackageEntity
import com.xayah.core.model.database.PackageExtraInfo
import com.xayah.core.model.database.PackageIndexInfo
import com.xayah.core.model.database.PackageInfo
import com.xayah.core.model.database.PackageStorageStats
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class ScheduleAppPickerLogicTest {

    private fun pkg(
        packageName: String,
        label: String,
        userId: Int,
        system: Boolean = false,
    ): PackageEntity = PackageEntity(
        id = 0,
        indexInfo = PackageIndexInfo(
            opType = OpType.BACKUP,
            packageName = packageName,
            userId = userId,
            compressionType = com.xayah.core.model.CompressionType.ZSTD,
            preserveId = 0L,
            cloud = "",
            backupDir = "",
        ),
        packageInfo = PackageInfo(
            label = label,
            versionName = "1.0",
            versionCode = 1L,
            flags = if (system) ApplicationInfo.FLAG_SYSTEM else 0,
            firstInstallTime = 0L,
            lastUpdateTime = 0L,
        ),
        extraInfo = PackageExtraInfo(
            uid = 10000,
            hasKeystore = false,
            permissions = emptyList(),
            ssaid = "",
            lastBackupTime = 0L,
            blocked = false,
            activated = false,
            firstUpdated = true,
            enabled = true,
        ),
        dataStates = PackageDataStates(),
        storageStats = PackageStorageStats(),
        dataStats = PackageDataStats(),
        displayStats = PackageDataStats(),
    )

    @Test
    fun mergeUsersIncludesOwnerAndXSpaceFromApps() {
        val apps = listOf(
            pkg("com.tencent.mm", "WeChat", 0),
            pkg("com.tencent.mm", "WeChat", 999),
        )
        val merged = mergeSchedulePickerUsers(
            systemUsers = listOf(UserInfo(0, "Owner")),
            backupApps = apps,
        )
        assertEquals(listOf(UserInfo(0, "Owner"), UserInfo(999, "XSpace")), merged)
    }

    @Test
    fun filterByUserIdSearchAndSystemFlag() {
        val apps = listOf(
            pkg("com.tencent.mm", "WeChat", 0),
            pkg("com.tencent.mm", "WeChat", 999),
            pkg("com.android.settings", "Settings", 0, system = true),
            pkg("org.telegram.messenger", "Telegram", 999),
        )

        val xspaceApps = filterSchedulePickerApps(apps, userId = 999, query = "", showSystemApps = false)
        assertEquals(listOf("com.tencent.mm", "org.telegram.messenger"), xspaceApps.map { it.packageName })

        val searchWechat = filterSchedulePickerApps(apps, userId = 999, query = "wechat", showSystemApps = false)
        assertEquals(listOf("com.tencent.mm"), searchWechat.map { it.packageName })

        val ownerWithSystem = filterSchedulePickerApps(apps, userId = 0, query = "", showSystemApps = true)
        assertEquals(2, ownerWithSystem.size)
    }

    @Test
    fun selectionPersistsPackageAtUserIdAndSupportsLegacyBarePackage() {
        val wx0 = pkg("com.tencent.mm", "WeChat", 0)
        val wx999 = pkg("com.tencent.mm", "WeChat", 999)

        // Legacy bare packageName matches both 0 and 999
        val legacy = setOf("com.tencent.mm")
        assertTrue(isScheduleAppSelected(wx0, legacy))
        assertTrue(isScheduleAppSelected(wx999, legacy))

        // Selecting 999 specifically stores com.tencent.mm@999
        val only999 = toggleScheduleAppSelection(emptySet(), wx999, select = true)
        assertEquals(setOf("com.tencent.mm@999"), only999)
        assertFalse(isScheduleAppSelected(wx0, only999))
        assertTrue(isScheduleAppSelected(wx999, only999))
        assertEquals(listOf("com.tencent.mm@999"), SchedulePackageSelector.normalize(only999))

        // Deselecting removes both key and legacy bare name
        val cleared = toggleScheduleAppSelection(legacy, wx999, select = false)
        assertTrue(cleared.isEmpty())
    }

    @Test
    fun safeAreaPaddingCompensatesMissingDialogInsetsWithoutDoublePadding() {
        // When dialog already reports full safeDrawing insets matching host, only breathing margin is added
        val normal = computePickerSafeAreaPadding(
            dialogSafeTopDp = 32f,
            hostSafeTopDp = 32f,
            dialogSafeBottomDp = 48f,
            hostSafeBottomDp = 48f,
            dialogSafeEndDp = 0f,
            hostSafeEndDp = 0f,
        )
        assertEquals(0f, normal.extraTopDp, 0.01f)
        assertEquals(16f, normal.extraBottomDp, 0.01f)
        assertEquals(8f, normal.extraEndDp, 0.01f)

        // When OEM dialog window drops system bar insets (0), host insets are compensated automatically
        val dropped = computePickerSafeAreaPadding(
            dialogSafeTopDp = 0f,
            hostSafeTopDp = 36f,
            dialogSafeBottomDp = 0f,
            hostSafeBottomDp = 48f,
            dialogSafeEndDp = 0f,
            hostSafeEndDp = 24f,
        )
        assertEquals(36f, dropped.extraTopDp, 0.01f)
        assertEquals(64f, dropped.extraBottomDp, 0.01f)
        assertEquals(32f, dropped.extraEndDp, 0.01f)
    }
}
