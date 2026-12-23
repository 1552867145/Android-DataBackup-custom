package com.xayah.feature.main.settings.about

import com.xayah.core.datastore.ConstantUtil
import org.junit.Assert.assertEquals
import org.junit.Test

class AboutMetadataTest {
    @Test
    fun `github link points to user custom repository`() {
        assertEquals(
            "https://github.com/1552867145/Android-DataBackup-custom",
            ConstantUtil.GITHUB_LINK,
        )
        assertEquals(
            "https://github.com/1552867145/Android-DataBackup-custom",
            ConstantUtil.DOC_LINK,
        )
    }
}
