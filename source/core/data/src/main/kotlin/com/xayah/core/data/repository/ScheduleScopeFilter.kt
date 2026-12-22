package com.xayah.core.data.repository

import android.content.pm.ApplicationInfo
import com.xayah.core.model.SchedulePackageSelector
import com.xayah.core.model.database.MediaEntity
import com.xayah.core.model.database.PackageEntity

/**
 * 纯函数：按定时计划的 [selectedPackages] 过滤候选备份应用集合，不修改任何实体的 [PackageEntity.extraInfo.activated]。
 * - [selectedPackages] 为空：选择全部未屏蔽的第三方应用（`FLAG_SYSTEM == 0`）。
 * - [selectedPackages] 非空：选择匹配 [SchedulePackageSelector.matches] 的未屏蔽应用。
 */
internal fun filterPackagesForSchedule(
    candidates: List<PackageEntity>,
    selectedPackages: List<String>,
): List<PackageEntity> {
    val unblocked = candidates.filter { it.extraInfo.blocked.not() }
    return if (selectedPackages.isEmpty()) {
        unblocked.filter { (it.packageInfo.flags and ApplicationInfo.FLAG_SYSTEM) == 0 }
    } else {
        unblocked.filter {
            SchedulePackageSelector.matches(it.packageName, it.userId, selectedPackages)
        }
    }
}

/**
 * 纯函数：过滤定时计划的目标文件目录集合，不修改任何实体的 [MediaEntity.extraInfo.activated]。
 * 与文件备份页全选同口径：未屏蔽且当前存在（`blocked == false && existed == true`）。
 */
internal fun filterFilesForSchedule(candidates: List<MediaEntity>): List<MediaEntity> =
    candidates.filter { it.extraInfo.blocked.not() && it.extraInfo.existed }
