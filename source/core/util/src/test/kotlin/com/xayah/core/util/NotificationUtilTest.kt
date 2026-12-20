package com.xayah.core.util

import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotEquals
import org.junit.Test

class NotificationUtilTest {
    @Test
    fun `foreground notification uses valid launcher small icon`() {
        assertNotEquals(0, NotificationUtil.ForegroundNotificationSmallIcon)
        assertEquals(R.mipmap.ic_launcher, NotificationUtil.ForegroundNotificationSmallIcon)
    }
}
