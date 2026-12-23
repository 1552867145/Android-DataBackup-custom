package com.xayah.core.network.util

import com.xayah.core.network.model.Release

object ReleaseUpdateMatcher {
    // 应用正式版 tag 形如 "v3.17.0"；排除预发布、草稿与配套工具等其他 release（如 companion-v1.0、phase2-*）
    private val appVersionTag = Regex("^v\\d")

    fun findLatestAppRelease(releases: List<Release>): Release? =
        releases
            .filter { !it.draft && !it.prerelease && appVersionTag.containsMatchIn(it.tagName) }
            .maxWithOrNull { a, b -> compareVersions(a.tagName, b.tagName) }

    fun isRemoteVersionNewer(remoteTagName: String, localVersionName: String): Boolean =
        compareVersions(remoteTagName, localVersionName) > 0

    fun resolveDownloadUrl(release: Release, flavorFeature: String, flavorAbi: String): String =
        release.assets.firstOrNull {
            it.url.contains(flavorFeature) && it.url.contains(flavorAbi)
        }?.url?.takeIf { it.isNotBlank() } ?: release.url

    fun compareVersions(left: String, right: String): Int {
        val a = parseVersion(left)
        val b = parseVersion(right)
        val coreLen = maxOf(a.core.size, b.core.size)
        for (i in 0 until coreLen) {
            val av = a.core.getOrElse(i) { 0 }
            val bv = b.core.getOrElse(i) { 0 }
            if (av != bv) return av.compareTo(bv)
        }
        val aPre = a.preRelease
        val bPre = b.preRelease
        if (aPre == null && bPre == null) return 0
        if (aPre == null) return 1
        if (bPre == null) return -1
        val preLen = maxOf(aPre.size, bPre.size)
        for (i in 0 until preLen) {
            val av = aPre.getOrNull(i) ?: return -1
            val bv = bPre.getOrNull(i) ?: return 1
            val aNum = av.toIntOrNull()
            val bNum = bv.toIntOrNull()
            val cmp = if (aNum != null && bNum != null) aNum.compareTo(bNum) else av.compareTo(bv)
            if (cmp != 0) return cmp
        }
        return 0
    }

    private data class ParsedVersion(
        val core: List<Int>,
        val preRelease: List<String>?,
    )

    private fun parseVersion(raw: String): ParsedVersion {
        val normalized = raw.trim().removePrefix("v").removePrefix("V")
        val dashIdx = normalized.indexOf('-')
        val corePart = if (dashIdx >= 0) normalized.substring(0, dashIdx) else normalized
        val prePart = if (dashIdx >= 0) normalized.substring(dashIdx + 1) else null
        val core = corePart.split('.').map { it.toIntOrNull() ?: 0 }
        val pre = prePart?.takeIf { it.isNotEmpty() }?.split('.', '-')
        return ParsedVersion(core = core, preRelease = pre)
    }
}
