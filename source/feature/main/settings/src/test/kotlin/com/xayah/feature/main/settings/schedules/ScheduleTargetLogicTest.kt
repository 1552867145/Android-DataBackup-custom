package com.xayah.feature.main.settings.schedules

import com.xayah.core.model.StorageMode
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class ScheduleTargetLogicTest {
    @Test
    fun `resolveEffectiveScheduleCloudName prefers selected then activated then first available`() {
        val clouds = listOf("NAS", "WebDAV-A", "FTP-B")

        assertEquals("FTP-B", resolveEffectiveScheduleCloudName("FTP-B", "WebDAV-A", clouds))
        assertEquals("WebDAV-A", resolveEffectiveScheduleCloudName("", "WebDAV-A", clouds))
        assertEquals("WebDAV-A", resolveEffectiveScheduleCloudName("DeletedCloud", "WebDAV-A", clouds))
        assertEquals("NAS", resolveEffectiveScheduleCloudName("", "DeletedActive", clouds))
        assertEquals("", resolveEffectiveScheduleCloudName("NAS", "WebDAV-A", emptyList()))
    }

    @Test
    fun `formatScheduleTargetSummary renders local and cloud labels`() {
        assertEquals("本地", formatScheduleTargetSummary(StorageMode.Local, ""))
        assertEquals("本地", formatScheduleTargetSummary(StorageMode.Local, "Ignored"))
        assertEquals("云端 (MyWebDAV)", formatScheduleTargetSummary(StorageMode.Cloud, "MyWebDAV"))
        assertEquals("云端", formatScheduleTargetSummary(StorageMode.Cloud, "   "))
    }

    @Test
    fun `canConfirmScheduleTarget allows local always and cloud only with valid account`() {
        assertTrue(canConfirmScheduleTarget(StorageMode.Local, ""))
        assertTrue(canConfirmScheduleTarget(StorageMode.Cloud, "MyWebDAV"))
        assertFalse(canConfirmScheduleTarget(StorageMode.Cloud, ""))
        assertFalse(canConfirmScheduleTarget(StorageMode.Cloud, "   "))
    }
}
