package com.xayah.core.model

import com.xayah.core.model.database.ScheduleEntity
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class SchedulePackageSelectorTest {
    @Test
    fun `empty selection matches all packages (legacy full backup)`() {
        assertTrue(SchedulePackageSelector.matches("com.tencent.mm", 0, emptyList()))
        assertTrue(SchedulePackageSelector.matches("com.tencent.mm", 999, emptyList()))
    }

    @Test
    fun `package-only entry matches all user profiles for that package`() {
        val selected = listOf("com.tencent.mm")
        assertTrue(SchedulePackageSelector.matches("com.tencent.mm", 0, selected))
        assertTrue(SchedulePackageSelector.matches("com.tencent.mm", 999, selected))
        assertFalse(SchedulePackageSelector.matches("com.example.other", 0, selected))
    }

    @Test
    fun `user-qualified entry matches only that user profile`() {
        val selected = listOf("com.tencent.mm@0")
        assertTrue(SchedulePackageSelector.matches("com.tencent.mm", 0, selected))
        assertFalse(SchedulePackageSelector.matches("com.tencent.mm", 999, selected))
        assertFalse(SchedulePackageSelector.matches("com.example.other", 0, selected))
    }

    @Test
    fun `normalize trims deduplicates and sorts entries`() {
        val normalized = SchedulePackageSelector.normalize(
            listOf(" com.b@0 ", "", "  ", "com.a@0", "com.b@0", "com.a@999")
        )
        assertEquals(listOf("com.a@0", "com.a@999", "com.b@0"), normalized)
    }

    @Test
    fun `schedule entity defaults selectedPackages to empty list and storageMode to Local`() {
        val entity = ScheduleEntity(
            name = "Daily 02:00",
            frequency = ScheduleFrequency.DAILY,
            hour = 2,
            minute = 0,
            scope = ScheduleScope.APPS_ALL,
        )
        assertTrue(entity.selectedPackages.isEmpty())
        assertEquals(StorageMode.Local, entity.storageMode)
        assertEquals("", entity.cloudName)
    }

    @Test
    fun `schedule entity preserves explicit cloud target configuration`() {
        val entity = ScheduleEntity(
            name = "Daily 03:00",
            frequency = ScheduleFrequency.DAILY,
            hour = 3,
            minute = 0,
            scope = ScheduleScope.APPS_ALL_FILES,
            storageMode = StorageMode.Cloud,
            cloudName = "MyWebDAV",
        )
        assertEquals(StorageMode.Cloud, entity.storageMode)
        assertEquals("MyWebDAV", entity.cloudName)
    }
}
