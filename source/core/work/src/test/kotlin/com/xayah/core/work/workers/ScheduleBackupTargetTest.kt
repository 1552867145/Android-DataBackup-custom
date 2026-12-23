package com.xayah.core.work.workers

import com.xayah.core.model.StorageMode
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

class ScheduleBackupTargetTest {
    @Test
    fun `local storage mode clears cloudName`() {
        val resolved = resolveScheduleBackupTarget(
            storageMode = StorageMode.Local,
            cloudName = "MyWebDAV",
        )
        assertEquals(StorageMode.Local, resolved.storageMode)
        assertNull(resolved.cloudName)
    }

    @Test
    fun `cloud storage mode trims and preserves explicit cloudName`() {
        val resolved = resolveScheduleBackupTarget(
            storageMode = StorageMode.Cloud,
            cloudName = "  MyWebDAV  ",
        )
        assertEquals(StorageMode.Cloud, resolved.storageMode)
        assertEquals("MyWebDAV", resolved.cloudName)
    }

    @Test
    fun `cloud storage mode with blank cloudName falls back to null for default activated account`() {
        val resolved = resolveScheduleBackupTarget(
            storageMode = StorageMode.Cloud,
            cloudName = "   ",
        )
        assertEquals(StorageMode.Cloud, resolved.storageMode)
        assertNull(resolved.cloudName)
    }
}
