package com.xayah.core.data.repository

import android.content.pm.ApplicationInfo
import com.xayah.core.model.CompressionType
import com.xayah.core.model.DataState
import com.xayah.core.model.OpType
import com.xayah.core.model.database.MediaEntity
import com.xayah.core.model.database.MediaExtraInfo
import com.xayah.core.model.database.MediaIndexInfo
import com.xayah.core.model.database.MediaInfo
import com.xayah.core.model.database.PackageDataStates
import com.xayah.core.model.database.PackageDataStats
import com.xayah.core.model.database.PackageEntity
import com.xayah.core.model.database.PackageExtraInfo
import com.xayah.core.model.database.PackageIndexInfo
import com.xayah.core.model.database.PackageInfo
import com.xayah.core.model.database.PackageStorageStats
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

class ScheduleScopeFilterTest {
    private fun packageEntity(
        id: Long,
        packageName: String,
        userId: Int = 0,
        isSystem: Boolean = false,
        blocked: Boolean = false,
        activated: Boolean = false,
        dataStates: PackageDataStates = PackageDataStates(),
        dataStats: PackageDataStats = PackageDataStats(),
    ) = PackageEntity(
        id = id,
        indexInfo = PackageIndexInfo(
            opType = OpType.BACKUP,
            packageName = packageName,
            userId = userId,
            compressionType = CompressionType.ZSTD,
            preserveId = 0L,
            cloud = "",
            backupDir = "",
        ),
        packageInfo = PackageInfo(
            label = packageName,
            versionName = "1.0",
            versionCode = 1L,
            flags = if (isSystem) ApplicationInfo.FLAG_SYSTEM else 0,
            firstInstallTime = 0L,
            lastUpdateTime = 0L,
        ),
        extraInfo = PackageExtraInfo(
            uid = 10000 + id.toInt(),
            hasKeystore = false,
            permissions = emptyList(),
            ssaid = "",
            lastBackupTime = 0L,
            blocked = blocked,
            activated = activated,
            firstUpdated = true,
            enabled = true,
        ),
        dataStates = dataStates,
        storageStats = PackageStorageStats(),
        dataStats = dataStats,
        displayStats = PackageDataStats(),
    )

    private fun mediaEntity(
        id: Long,
        name: String,
        blocked: Boolean = false,
        existed: Boolean = true,
        activated: Boolean = false,
    ) = MediaEntity(
        id = id,
        indexInfo = MediaIndexInfo(
            opType = OpType.BACKUP,
            name = name,
            compressionType = CompressionType.TAR,
            preserveId = 0L,
            cloud = "",
            backupDir = "",
        ),
        mediaInfo = MediaInfo(
            path = "/storage/emulated/0/$name",
            dataBytes = 0L,
            displayBytes = 0L,
        ),
        extraInfo = MediaExtraInfo(
            lastBackupTime = 0L,
            blocked = blocked,
            activated = activated,
            existed = existed,
        ),
    )

    @Test
    fun `empty selectedPackages selects all unblocked third-party apps without mutating activated flags`() {
        val candidates = listOf(
            packageEntity(id = 1, packageName = "com.user.checked", activated = true),
            packageEntity(id = 2, packageName = "com.user.unchecked", activated = false),
            packageEntity(id = 3, packageName = "com.user.blocked", blocked = true, activated = true),
            packageEntity(id = 4, packageName = "com.android.system", isSystem = true, activated = true),
            packageEntity(id = 5, packageName = "com.user.dual", userId = 999, activated = false),
        )
        val activatedBefore = candidates.associate { it.id to it.extraInfo.activated }

        val selected = filterPackagesForSchedule(candidates, selectedPackages = emptyList())

        assertEquals(listOf(1L, 2L, 5L), selected.map { it.id })
        assertEquals(activatedBefore, candidates.associate { it.id to it.extraInfo.activated })
    }

    @Test
    fun `non-empty selectedPackages with userId matches only target user and preserves activated flags`() {
        val candidates = listOf(
            packageEntity(id = 1, packageName = "com.chat.app", userId = 0, activated = false),
            packageEntity(id = 2, packageName = "com.chat.app", userId = 999, activated = true),
            packageEntity(id = 3, packageName = "com.other.manual", userId = 0, activated = true),
            packageEntity(id = 4, packageName = "com.blocked.app", userId = 0, blocked = true, activated = false),
            packageEntity(id = 5, packageName = "com.android.notes", userId = 0, isSystem = true, activated = false),
        )
        val activatedBefore = candidates.associate { it.id to it.extraInfo.activated }

        val selected = filterPackagesForSchedule(
            candidates = candidates,
            selectedPackages = listOf("com.chat.app@0", "com.blocked.app@0", "com.android.notes@0"),
        )

        assertEquals(listOf(1L, 5L), selected.map { it.id })
        assertEquals(activatedBefore, candidates.associate { it.id to it.extraInfo.activated })
    }

    @Test
    fun `non-empty selectedPackages without userId matches all unblocked profiles for that package`() {
        val candidates = listOf(
            packageEntity(id = 1, packageName = "com.chat.app", userId = 0, activated = false),
            packageEntity(id = 2, packageName = "com.chat.app", userId = 999, activated = true),
            packageEntity(id = 3, packageName = "com.chat.app", userId = 10, blocked = true, activated = false),
            packageEntity(id = 4, packageName = "com.other.app", userId = 0, activated = true),
        )
        val activatedBefore = candidates.associate { it.id to it.extraInfo.activated }

        val selected = filterPackagesForSchedule(
            candidates = candidates,
            selectedPackages = listOf("com.chat.app"),
        )

        assertEquals(listOf(1L, 2L), selected.map { it.id })
        assertEquals(activatedBefore, candidates.associate { it.id to it.extraInfo.activated })
    }

    @Test
    fun `non-empty selectedPackages with no match returns empty list and leaves activated flags untouched`() {
        val candidates = listOf(
            packageEntity(id = 1, packageName = "com.manual.one", activated = true),
            packageEntity(id = 2, packageName = "com.manual.two", activated = false),
        )
        val activatedBefore = candidates.associate { it.id to it.extraInfo.activated }

        val selected = filterPackagesForSchedule(
            candidates = candidates,
            selectedPackages = listOf("com.missing.app@0"),
        )

        assertTrue(selected.isEmpty())
        assertEquals(activatedBefore, candidates.associate { it.id to it.extraInfo.activated })
    }

    @Test
    fun `filterFilesForSchedule keeps only unblocked existing entries without mutating activated flags`() {
        val candidates = listOf(
            mediaEntity(id = 1, name = "Pictures", blocked = false, existed = true, activated = true),
            mediaEntity(id = 2, name = "Documents", blocked = false, existed = true, activated = false),
            mediaEntity(id = 3, name = "Missing", blocked = false, existed = false, activated = true),
            mediaEntity(id = 4, name = "Blocked", blocked = true, existed = true, activated = true),
        )
        val activatedBefore = candidates.associate { it.id to it.extraInfo.activated }

        val selected = filterFilesForSchedule(candidates)

        assertEquals(listOf(1L, 2L), selected.map { it.id })
        assertEquals(activatedBefore, candidates.associate { it.id to it.extraInfo.activated })
    }

    @Test
    fun `calculatePackageRawBytes sums selected data types for explicit schedule packages`() {
        val packages = listOf(
            packageEntity(
                id = 1,
                packageName = "com.a",
                activated = false,
                dataStates = PackageDataStates(
                    apkState = DataState.Selected,
                    userState = DataState.Selected,
                    userDeState = DataState.NotSelected,
                    dataState = DataState.NotSelected,
                    obbState = DataState.NotSelected,
                    mediaState = DataState.NotSelected,
                ),
                dataStats = PackageDataStats(
                    apkBytes = 100L,
                    userBytes = 250L,
                    userDeBytes = 999L,
                    dataBytes = 500L,
                ),
            ),
            packageEntity(
                id = 2,
                packageName = "com.b",
                activated = false,
                dataStates = PackageDataStates(
                    apkState = DataState.NotSelected,
                    userState = DataState.NotSelected,
                    userDeState = DataState.Selected,
                    dataState = DataState.Selected,
                    obbState = DataState.Selected,
                    mediaState = DataState.Selected,
                ),
                dataStats = PackageDataStats(
                    apkBytes = 888L,
                    userDeBytes = 10L,
                    dataBytes = 20L,
                    obbBytes = 30L,
                    mediaBytes = 40L,
                ),
            ),
        )

        assertEquals(450.0, TaskRepository.calculatePackageRawBytes(packages), 0.0)
    }
}
