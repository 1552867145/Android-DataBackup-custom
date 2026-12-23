package com.xayah.core.service

import com.xayah.core.model.CompressionType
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
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Test

class BackupSelectionScopeTest {
    private fun packageEntity(
        id: Long,
        packageName: String,
        activated: Boolean,
        lastBackupTime: Long = 0L,
    ) = PackageEntity(
        id = id,
        indexInfo = PackageIndexInfo(
            opType = OpType.BACKUP,
            packageName = packageName,
            userId = 0,
            compressionType = CompressionType.ZSTD,
            preserveId = 0L,
            cloud = "",
            backupDir = "",
        ),
        packageInfo = PackageInfo(
            label = packageName,
            versionName = "1.0",
            versionCode = 1L,
            flags = 0,
            firstInstallTime = 0L,
            lastUpdateTime = 0L,
        ),
        extraInfo = PackageExtraInfo(
            uid = 10000 + id.toInt(),
            hasKeystore = false,
            permissions = emptyList(),
            ssaid = "",
            lastBackupTime = lastBackupTime,
            blocked = false,
            activated = activated,
            firstUpdated = true,
            enabled = true,
        ),
        dataStates = PackageDataStates(),
        storageStats = PackageStorageStats(),
        dataStats = PackageDataStats(),
        displayStats = PackageDataStats(),
    )

    private fun mediaEntity(
        id: Long,
        name: String,
        activated: Boolean,
        lastBackupTime: Long = 0L,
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
            lastBackupTime = lastBackupTime,
            blocked = false,
            activated = activated,
            existed = true,
        ),
    )

    @Test
    fun `resolvePackagesForBackup uses explicit list without querying global activated`() = runBlocking {
        var globalQueried = false
        val scheduled = listOf(packageEntity(id = 10, packageName = "com.scheduled.app", activated = false))

        val resolved = resolvePackagesForBackup(BackupSelectionScope.ExplicitPackages(scheduled)) {
            globalQueried = true
            listOf(packageEntity(id = 99, packageName = "com.manual.app", activated = true))
        }

        assertFalse("ExplicitPackages must never query global activated", globalQueried)
        assertEquals(listOf(10L), resolved.map { it.id })
    }

    @Test
    fun `resolvePackagesForBackup honors empty explicit list without falling back to global`() = runBlocking {
        var globalQueried = false

        val resolved = resolvePackagesForBackup(BackupSelectionScope.ExplicitPackages(emptyList())) {
            globalQueried = true
            listOf(packageEntity(id = 99, packageName = "com.manual.app", activated = true))
        }

        assertFalse(globalQueried)
        assertTrue(resolved.isEmpty())
    }

    @Test
    fun `resolvePackagesForBackup queries global activated for GlobalActivated scope`() = runBlocking {
        var globalQueried = false
        val manual = listOf(packageEntity(id = 99, packageName = "com.manual.app", activated = true))

        val resolved = resolvePackagesForBackup(BackupSelectionScope.GlobalActivated) {
            globalQueried = true
            manual
        }

        assertTrue(globalQueried)
        assertEquals(listOf(99L), resolved.map { it.id })
    }

    @Test
    fun `resolvePackagesForBackup rejects mismatched ExplicitMedia scope`() = runBlocking {
        var globalQueried = false
        try {
            resolvePackagesForBackup(BackupSelectionScope.ExplicitMedia(emptyList())) {
                globalQueried = true
                emptyList()
            }
            fail("Expected IllegalStateException for mismatched ExplicitMedia scope")
        } catch (_: IllegalStateException) {
            // Expected
        }
        assertFalse(globalQueried)
    }

    @Test
    fun `resolveMediaForBackup uses explicit list without querying global activated`() = runBlocking {
        var globalQueried = false
        val scheduled = listOf(mediaEntity(id = 20, name = "Pictures", activated = false))

        val resolved = resolveMediaForBackup(BackupSelectionScope.ExplicitMedia(scheduled)) {
            globalQueried = true
            listOf(mediaEntity(id = 88, name = "ManualOnly", activated = true))
        }

        assertFalse("ExplicitMedia must never query global activated", globalQueried)
        assertEquals(listOf(20L), resolved.map { it.id })
    }

    @Test
    fun `resolveMediaForBackup queries global activated for GlobalActivated scope`() = runBlocking {
        var globalQueried = false
        val manual = listOf(mediaEntity(id = 88, name = "ManualOnly", activated = true))

        val resolved = resolveMediaForBackup(BackupSelectionScope.GlobalActivated) {
            globalQueried = true
            manual
        }

        assertTrue(globalQueried)
        assertEquals(listOf(88L), resolved.map { it.id })
    }

    @Test
    fun `resolveMediaForBackup rejects mismatched ExplicitPackages scope`() = runBlocking {
        var globalQueried = false
        try {
            resolveMediaForBackup(BackupSelectionScope.ExplicitPackages(emptyList())) {
                globalQueried = true
                emptyList()
            }
            fail("Expected IllegalStateException for mismatched ExplicitPackages scope")
        } catch (_: IllegalStateException) {
            // Expected
        }
        assertFalse(globalQueried)
    }

    @Test
    fun `shouldResetBackupList resets only for GlobalActivated when preference enabled`() {
        assertTrue(shouldResetBackupList(BackupSelectionScope.GlobalActivated, resetBackupListEnabled = true))
        assertFalse(shouldResetBackupList(BackupSelectionScope.GlobalActivated, resetBackupListEnabled = false))
        assertFalse(shouldResetBackupList(BackupSelectionScope.ExplicitPackages(emptyList()), resetBackupListEnabled = true))
        assertFalse(shouldResetBackupList(BackupSelectionScope.ExplicitPackages(emptyList()), resetBackupListEnabled = false))
        assertFalse(shouldResetBackupList(BackupSelectionScope.ExplicitMedia(emptyList()), resetBackupListEnabled = true))
        assertFalse(shouldResetBackupList(BackupSelectionScope.ExplicitMedia(emptyList()), resetBackupListEnabled = false))
    }

    @Test
    fun `preservePackageActivatedFlag preserves latest manual flag for explicit scope without mutating snapshot`() {
        val snapshot = packageEntity(id = 1, packageName = "com.app", activated = false, lastBackupTime = 12345L)
        val scope = BackupSelectionScope.ExplicitPackages(listOf(snapshot))

        val checkedDuringRun = preservePackageActivatedFlag(snapshot, scope, latestActivated = true)
        assertTrue(checkedDuringRun.extraInfo.activated)
        assertEquals(12345L, checkedDuringRun.extraInfo.lastBackupTime)
        assertFalse("Original snapshot extraInfo must not be mutated", snapshot.extraInfo.activated)

        val uncheckedSnapshot = packageEntity(id = 2, packageName = "com.app2", activated = true, lastBackupTime = 67890L)
        val uncheckedDuringRun = preservePackageActivatedFlag(uncheckedSnapshot, scope, latestActivated = false)
        assertFalse(uncheckedDuringRun.extraInfo.activated)
        assertEquals(67890L, uncheckedDuringRun.extraInfo.lastBackupTime)
        assertTrue(uncheckedSnapshot.extraInfo.activated)

        val missingRow = preservePackageActivatedFlag(uncheckedSnapshot, scope, latestActivated = null)
        assertTrue(missingRow.extraInfo.activated)

        val globalUnchanged = preservePackageActivatedFlag(
            entity = uncheckedSnapshot,
            scope = BackupSelectionScope.GlobalActivated,
            latestActivated = false,
        )
        assertTrue(globalUnchanged.extraInfo.activated)
    }

    @Test
    fun `preserveMediaActivatedFlag preserves latest manual flag for explicit scope without mutating snapshot`() {
        val snapshot = mediaEntity(id = 1, name = "Pictures", activated = false, lastBackupTime = 11111L)
        val scope = BackupSelectionScope.ExplicitMedia(listOf(snapshot))

        val checkedDuringRun = preserveMediaActivatedFlag(snapshot, scope, latestActivated = true)
        assertTrue(checkedDuringRun.extraInfo.activated)
        assertEquals(11111L, checkedDuringRun.extraInfo.lastBackupTime)
        assertFalse("Original snapshot extraInfo must not be mutated", snapshot.extraInfo.activated)

        val uncheckedSnapshot = mediaEntity(id = 2, name = "Docs", activated = true, lastBackupTime = 22222L)
        val uncheckedDuringRun = preserveMediaActivatedFlag(uncheckedSnapshot, scope, latestActivated = false)
        assertFalse(uncheckedDuringRun.extraInfo.activated)
        assertEquals(22222L, uncheckedDuringRun.extraInfo.lastBackupTime)
        assertTrue(uncheckedSnapshot.extraInfo.activated)

        val missingRow = preserveMediaActivatedFlag(uncheckedSnapshot, scope, latestActivated = null)
        assertTrue(missingRow.extraInfo.activated)

        val globalUnchanged = preserveMediaActivatedFlag(
            entity = uncheckedSnapshot,
            scope = BackupSelectionScope.GlobalActivated,
            latestActivated = false,
        )
        assertTrue(globalUnchanged.extraInfo.activated)
    }

    @Test
    fun `canReuseInitializedService allows idempotent re-entry only for GlobalActivated`() {
        val explicitPkg = BackupSelectionScope.ExplicitPackages(emptyList())
        val explicitMedia = BackupSelectionScope.ExplicitMedia(emptyList())

        assertTrue(canReuseInitializedService(BackupSelectionScope.GlobalActivated, BackupSelectionScope.GlobalActivated))
        assertFalse(canReuseInitializedService(BackupSelectionScope.GlobalActivated, explicitPkg))
        assertFalse(canReuseInitializedService(BackupSelectionScope.GlobalActivated, explicitMedia))
        assertFalse(canReuseInitializedService(explicitPkg, BackupSelectionScope.GlobalActivated))
        assertFalse(canReuseInitializedService(explicitPkg, explicitPkg))
        assertFalse(canReuseInitializedService(explicitMedia, BackupSelectionScope.GlobalActivated))
        assertFalse(canReuseInitializedService(explicitMedia, explicitMedia))
    }

    @Test
    fun `cloudName propagates on explicit scopes and remains null on GlobalActivated`() {
        assertEquals(null, BackupSelectionScope.GlobalActivated.cloudName)
        assertEquals(null, BackupSelectionScope.ExplicitPackages(emptyList()).cloudName)
        assertEquals("MyWebDAV", BackupSelectionScope.ExplicitPackages(emptyList(), cloudName = "MyWebDAV").cloudName)
        assertEquals("HomeNAS", BackupSelectionScope.ExplicitMedia(emptyList(), cloudName = "HomeNAS").cloudName)
    }
}
