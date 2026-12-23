package com.xayah.core.network.util

import com.xayah.core.network.model.Asset
import com.xayah.core.network.model.Release
import com.xayah.core.network.retrofit.GitHubRepository
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class ReleaseUpdateMatcherTest {
    @Test
    fun `github repository points to user custom repository`() {
        assertEquals(
            "https://api.github.com/repos/1552867145/Android-DataBackup-custom/",
            GitHubRepository.BASE_URL,
        )
    }

    @Test
    fun `findLatestAppRelease ignores prereleases drafts and non-app tags`() {
        val releases = listOf(
            Release(tagName = "phase2-v3.16.3-headfix5-20261219", prerelease = true),
            Release(tagName = "companion-v1.0.0", prerelease = false),
            Release(tagName = "v3.18.0-beta.1", prerelease = true),
            Release(tagName = "v3.19.0", draft = true),
            Release(tagName = "v3.16.1", prerelease = false),
            Release(tagName = "v3.17.0", prerelease = false),
        )
        val latest = ReleaseUpdateMatcher.findLatestAppRelease(releases)
        assertEquals("v3.17.0", latest?.tagName)
    }

    @Test
    fun `findLatestAppRelease returns null when only prereleases exist`() {
        val releases = listOf(
            Release(tagName = "phase2-v3.16.3-headfix5-20261219", prerelease = true),
            Release(tagName = "v3.17.0-rc.1", prerelease = true),
        )
        assertNull(ReleaseUpdateMatcher.findLatestAppRelease(releases))
    }

    @Test
    fun `isRemoteVersionNewer compares semantic versions properly`() {
        assertTrue(ReleaseUpdateMatcher.isRemoteVersionNewer("v3.17.0", "3.16.3-headfix.5"))
        assertTrue(ReleaseUpdateMatcher.isRemoteVersionNewer("v3.17.1", "3.17.0"))
        assertTrue(ReleaseUpdateMatcher.isRemoteVersionNewer("v3.17.10", "3.17.2"))
        assertTrue(ReleaseUpdateMatcher.isRemoteVersionNewer("v3.17.0", "3.17.0-rc.1"))
        assertFalse(ReleaseUpdateMatcher.isRemoteVersionNewer("v3.17.0", "3.17.0"))
        assertFalse(ReleaseUpdateMatcher.isRemoteVersionNewer("v3.16.1", "3.17.0"))
        assertFalse(ReleaseUpdateMatcher.isRemoteVersionNewer("v3.17.0-rc.1", "3.17.0"))
    }

    @Test
    fun `resolveDownloadUrl selects matching flavor and abi or falls back to release url`() {
        val release = Release(
            url = "https://github.com/1552867145/Android-DataBackup-custom/releases/tag/v3.17.0",
            tagName = "v3.17.0",
            assets = listOf(
                Asset(url = "https://github.com/1552867145/Android-DataBackup-custom/releases/download/v3.17.0/DataBackup-3.17.0-arm64-v8a-premium-release.apk"),
                Asset(url = "https://github.com/1552867145/Android-DataBackup-custom/releases/download/v3.17.0/SHA256SUMS"),
            ),
        )
        assertEquals(
            "https://github.com/1552867145/Android-DataBackup-custom/releases/download/v3.17.0/DataBackup-3.17.0-arm64-v8a-premium-release.apk",
            ReleaseUpdateMatcher.resolveDownloadUrl(release, "premium", "arm64-v8a"),
        )
        assertEquals(
            release.url,
            ReleaseUpdateMatcher.resolveDownloadUrl(release, "foss", "armeabi-v7a"),
        )
    }
}
