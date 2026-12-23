package com.xayah.core.service

import com.xayah.core.model.database.MediaEntity
import com.xayah.core.model.database.PackageEntity

/**
 * 备份任务初始化时的目标范围：
 * - [GlobalActivated]：手动备份默认模式，从数据库全局 `extraInfo.activated` 读取目标，
 *   且任务完成后遵循用户「备份完成后取消勾选所选项」设置。
 * - [ExplicitPackages] / [ExplicitMedia]：定时计划等隔离任务显式传入的目标快照，
 *   不读取也不修改全局勾选状态，写回 `lastBackupTime` 时保留库内最新的手动勾选态，
 *   任务结束后绝不按 `readResetBackupList` 清空用户的手动勾选。
 */
sealed interface BackupSelectionScope {
    val cloudName: String? get() = null

    data object GlobalActivated : BackupSelectionScope
    data class ExplicitPackages(
        val packages: List<PackageEntity>,
        override val cloudName: String? = null,
    ) : BackupSelectionScope

    data class ExplicitMedia(
        val media: List<MediaEntity>,
        override val cloudName: String? = null,
    ) : BackupSelectionScope
}

/**
 * 绑定到的备份/处理服务实例已被其他作用域初始化时抛出，
 * 防止定时计划静默复用旧服务实例或手动 UI 劫持正在执行的定时任务。
 */
class ProcessingServiceBusyException(message: String) : IllegalStateException(message)

/**
 * 决定 `AbstractProcessingService.initialize(selectionScope)` 在服务已初始化时是否允许幂等重入：
 * - 仅当既有作用域与本次请求均为 [BackupSelectionScope.GlobalActivated] 时允许复用（兼容 Compose 重组导致的重复 Initialize）。
 * - 任一方为显式作用域（定时计划）时禁止复用，避免串用旧任务或跨计划污染范围。
 */
internal fun canReuseInitializedService(
    existingScope: BackupSelectionScope,
    requestedScope: BackupSelectionScope,
): Boolean = existingScope == BackupSelectionScope.GlobalActivated &&
    requestedScope == BackupSelectionScope.GlobalActivated

internal suspend fun resolvePackagesForBackup(
    scope: BackupSelectionScope,
    queryGlobalActivated: suspend () -> List<PackageEntity>,
): List<PackageEntity> = when (scope) {
    is BackupSelectionScope.ExplicitPackages -> scope.packages
    BackupSelectionScope.GlobalActivated -> queryGlobalActivated()
    is BackupSelectionScope.ExplicitMedia -> error("ExplicitMedia scope cannot be used for package backup")
}

internal suspend fun resolveMediaForBackup(
    scope: BackupSelectionScope,
    queryGlobalActivated: suspend () -> List<MediaEntity>,
): List<MediaEntity> = when (scope) {
    is BackupSelectionScope.ExplicitMedia -> scope.media
    BackupSelectionScope.GlobalActivated -> queryGlobalActivated()
    is BackupSelectionScope.ExplicitPackages -> error("ExplicitPackages scope cannot be used for media backup")
}

internal fun shouldResetBackupList(
    scope: BackupSelectionScope,
    resetBackupListEnabled: Boolean,
): Boolean = scope == BackupSelectionScope.GlobalActivated && resetBackupListEnabled

internal fun preservePackageActivatedFlag(
    entity: PackageEntity,
    scope: BackupSelectionScope,
    latestActivated: Boolean?,
): PackageEntity = if (scope is BackupSelectionScope.ExplicitPackages && latestActivated != null) {
    entity.copy(extraInfo = entity.extraInfo.copy(activated = latestActivated))
} else {
    entity
}

internal fun preserveMediaActivatedFlag(
    entity: MediaEntity,
    scope: BackupSelectionScope,
    latestActivated: Boolean?,
): MediaEntity = if (scope is BackupSelectionScope.ExplicitMedia && latestActivated != null) {
    entity.copy(extraInfo = entity.extraInfo.copy(activated = latestActivated))
} else {
    entity
}
