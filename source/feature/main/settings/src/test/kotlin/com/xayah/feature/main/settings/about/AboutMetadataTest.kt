package com.xayah.feature.main.settings.about

import com.google.gson.Gson
import com.google.gson.reflect.TypeToken
import com.xayah.core.datastore.ConstantUtil
import com.xayah.core.model.ContributorItem
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File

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

    @Test
    fun `contributors json places 1552867145 first before existing contributors`() {
        val rawFile = File("src/main/res/raw/contributors.json")
        assertTrue("Expected ${rawFile.absolutePath} to exist", rawFile.isFile)
        val type = object : TypeToken<List<ContributorItem>>() {}.type
        val contributors: List<ContributorItem> = Gson().fromJson(rawFile.readText(), type)
        assertTrue(contributors.size >= 6)
        assertEquals("1552867145", contributors[0].name)
        assertEquals("https://github.com/1552867145", contributors[0].link)
        assertEquals("https://avatars.githubusercontent.com/u/74847114?v=4", contributors[0].avatar)
        assertEquals("boluo4169-commits", contributors[1].name)
        assertEquals("XayahSuSuSu", contributors[2].name)
    }
}
