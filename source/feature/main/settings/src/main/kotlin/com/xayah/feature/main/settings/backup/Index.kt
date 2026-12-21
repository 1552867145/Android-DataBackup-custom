package com.xayah.feature.main.settings.backup

import android.annotation.SuppressLint
import androidx.compose.animation.AnimatedVisibility
import androidx.compose.animation.ExperimentalAnimationApi
import androidx.compose.animation.expandVertically
import androidx.compose.animation.fadeIn
import androidx.compose.animation.fadeOut
import androidx.compose.animation.shrinkVertically
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.ExperimentalLayoutApi
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.verticalScroll
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.outlined.Info
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.Icon
import androidx.compose.material3.Text
import androidx.compose.material3.TopAppBarDefaults
import androidx.compose.material3.rememberTopAppBarState
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.res.stringArrayResource
import androidx.compose.ui.res.stringResource
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import com.xayah.core.datastore.KeySnapshotStrict
import com.xayah.core.datastore.KeySnapshotWeekly
import com.xayah.core.datastore.readSnapshotCheckResult
import com.xayah.core.work.WorkManagerInitializer
import com.xayah.core.datastore.KeyBackupConfigs
import com.xayah.core.datastore.KeyBackupItself
import com.xayah.core.datastore.KeyCheckKeystore
import com.xayah.core.datastore.KeyCloudPkgOnlyDir
import com.xayah.core.datastore.KeyCompressionTest
import com.xayah.core.datastore.KeyFollowSymlinks
import com.xayah.core.datastore.KeyPreserveBackups
import com.xayah.core.datastore.readMediaBackupStrategy
import com.xayah.core.datastore.readCompressionLevel
import com.xayah.core.datastore.readCompressionThreads
import com.xayah.core.datastore.readCompressionType
import com.xayah.core.datastore.readCloudSplitSize
import com.xayah.core.datastore.readCloudUploadPartIntervalSec
import com.xayah.core.datastore.readKillAppOption
import com.xayah.core.datastore.readMaxPreserveCount
import com.xayah.core.datastore.readMaxPreserveMediaCount
import com.xayah.core.datastore.readPreserveBackups
import com.xayah.core.datastore.saveMediaBackupStrategy
import com.xayah.core.datastore.saveCompressionLevel
import com.xayah.core.datastore.saveCompressionThreads
import com.xayah.core.datastore.saveCloudSplitSize
import com.xayah.core.datastore.saveCloudUploadPartIntervalSec
import com.xayah.core.datastore.saveKillAppOption
import com.xayah.core.datastore.saveMaxPreserveCount
import com.xayah.core.datastore.saveMaxPreserveMediaCount
import com.xayah.core.model.CompressionType
import com.xayah.core.model.CloudSplitSize
import com.xayah.core.model.KillAppOption
import com.xayah.core.model.MediaBackupStrategy
import com.xayah.core.model.util.formatSize
import com.xayah.core.model.util.indexOf
import com.xayah.core.ui.component.Clickable
import com.xayah.core.ui.component.InnerBottomSpacer
import com.xayah.core.ui.component.LocalSlotScope
import com.xayah.core.ui.component.Selectable
import com.xayah.core.ui.component.Slideable
import com.xayah.core.ui.component.Switchable
import com.xayah.core.ui.component.select
import com.xayah.core.ui.model.DialogRadioItem
import com.xayah.core.ui.token.SizeTokens
import com.xayah.core.util.DateUtil
import com.xayah.core.util.SnapshotCheckpointStore
import com.xayah.feature.main.settings.R
import com.xayah.feature.main.settings.SettingsScaffold
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlin.math.roundToInt
import androidx.compose.ui.text.font.FontWeight
import com.xayah.core.ui.theme.ThemedColorSchemeKeyTokens
import com.xayah.core.ui.theme.value
import com.xayah.core.datastore.KeyCustomCompressionLevel
import com.xayah.core.datastore.readCustomCompressionLevel
import com.xayah.core.datastore.KeyCustomCompressionThreads
import com.xayah.core.datastore.readCustomCompressionThreads

@SuppressLint("StringFormatInvalid")
@ExperimentalLayoutApi
@ExperimentalAnimationApi
@ExperimentalMaterial3Api
@Composable
fun PageBackupSettings() {
    val context = LocalContext.current
    val dialogState = LocalSlotScope.current!!.dialogSlot
    val scrollBehavior = TopAppBarDefaults.exitUntilCollapsedScrollBehavior(rememberTopAppBarState())

    SettingsScaffold(
        scrollBehavior = scrollBehavior,
        title = stringResource(id = R.string.backup_settings),
        actions = {}
    ) {
        Column(
            modifier = Modifier
                .verticalScroll(rememberScrollState())
                .fillMaxSize(),
            verticalArrangement = Arrangement.spacedBy(SizeTokens.Level24)
        ) {
            Column {
                val items = stringArrayResource(id = R.array.kill_app_options)
                val dialogItems by remember(items) {
                    mutableStateOf(items.mapIndexed { index, s ->
                        DialogRadioItem(enum = KillAppOption.indexOf(index), title = s, desc = null)
                    })
                }
                val currentOption by context.readKillAppOption().collectAsStateWithLifecycle(initialValue = KillAppOption.OPTION_II)
                val currentIndex by remember(currentOption) { mutableIntStateOf(currentOption.ordinal) }
                Selectable(
                    title = stringResource(id = R.string.kill_app_options),
                    value = stringResource(id = R.string.kill_app_options_desc),
                    current = items[currentIndex]
                ) {
                    val (state, selectedIndex) = dialogState.select(
                        title = context.getString(R.string.kill_app_options),
                        defIndex = currentIndex,
                        items = dialogItems
                    )
                    if (state.isConfirm) {
                        context.saveKillAppOption(dialogItems[selectedIndex].enum!!)
                    }
                }

                val scope = rememberCoroutineScope()
                val splitSizeOptions = stringArrayResource(id = R.array.cloud_split_size_options)
                val splitSizeDialogItems by remember(splitSizeOptions) {
                    mutableStateOf(splitSizeOptions.mapIndexed { index, s ->
                        val option = CloudSplitSize.indexOf(index)
                        val desc = when (option) {
                            CloudSplitSize.SIZE_128M, CloudSplitSize.SIZE_256M ->
                                context.getString(R.string.cloud_split_size_note_small)
                            CloudSplitSize.SIZE_512M ->
                                context.getString(R.string.cloud_split_size_rec_512m)
                            CloudSplitSize.SIZE_1G ->
                                context.getString(R.string.cloud_split_size_rec_1g)
                            CloudSplitSize.SIZE_4G ->
                                context.getString(R.string.cloud_split_size_note_4g)
                            else -> null
                        }
                        DialogRadioItem(enum = option, title = s, desc = desc)
                    })
                }

                val splitSize by context.readCloudSplitSize().collectAsStateWithLifecycle(initialValue = CloudSplitSize.DISABLED)
                val splitSizeIndex by remember(splitSize) { mutableIntStateOf(splitSize.ordinal) }
                // 行点击打开选择弹窗（关闭 / 128 MB / 256 MB / 512 MB [推荐] / 1 GB / 2 GB / 4 GB）
                suspend fun pickSplitSize() {
                    val (state, selectedIndex) = dialogState.select(
                        title = context.getString(R.string.cloud_split_size),
                        defIndex = splitSizeIndex,
                        items = splitSizeDialogItems
                    )
                    if (state.isConfirm) {
                        context.saveCloudSplitSize(splitSizeDialogItems[selectedIndex].enum!!)
                    }
                }
                Selectable(
                    title = stringResource(id = R.string.cloud_split_size),
                    value = stringResource(id = R.string.cloud_split_size_desc),
                    current = splitSizeOptions[splitSizeIndex],
                    titleTrailingContent = {
                        Icon(
                            imageVector = Icons.Outlined.Info,
                            contentDescription = null,
                            modifier = Modifier
                                .size(SizeTokens.Level16)
                                .clickable {
                                    scope.launch {
                                        dialogState.open(
                                            initialState = Unit,
                                            title = context.getString(R.string.cloud_split_size),
                                            icon = Icons.Outlined.Info,
                                            confirmText = context.getString(R.string.got_it),
                                            dismissText = context.getString(R.string.cancel),
                                        ) { _ ->
                                            Text(text = context.getString(R.string.cloud_split_size_help))
                                        }
                                    }
                                },
                        )
                    },
                ) {
                    pickSplitSize()
                }

                // T1 + T3：可配基础卷间间隔（默认 0s 自适应）
                val intervalValues = remember { listOf(0, 2, 5, 10) }
                val intervalLabels = remember {
                    listOf(
                        context.getString(R.string.cloud_upload_part_interval_auto),
                        context.getString(R.string.cloud_upload_part_interval_2s),
                        context.getString(R.string.cloud_upload_part_interval_5s),
                        context.getString(R.string.cloud_upload_part_interval_10s),
                    )
                }
                val intervalDialogItems by remember(intervalLabels) {
                    mutableStateOf(intervalValues.mapIndexed { idx, sec ->
                        DialogRadioItem(enum = sec, title = intervalLabels[idx], desc = null)
                    })
                }
                val currentIntervalSec by context.readCloudUploadPartIntervalSec().collectAsStateWithLifecycle(initialValue = 0)
                val currentIntervalIndex = remember(currentIntervalSec) {
                    intervalValues.indexOf(currentIntervalSec).takeIf { it >= 0 } ?: 0
                }
                Selectable(
                    title = stringResource(id = R.string.cloud_upload_part_interval),
                    value = stringResource(id = R.string.cloud_upload_part_interval_desc),
                    current = intervalLabels[currentIntervalIndex],
                    titleTrailingContent = {
                        Icon(
                            imageVector = Icons.Outlined.Info,
                            contentDescription = null,
                            modifier = Modifier
                                .size(SizeTokens.Level16)
                                .clickable {
                                    scope.launch {
                                        dialogState.open(
                                            initialState = Unit,
                                            title = context.getString(R.string.cloud_upload_part_interval),
                                            icon = Icons.Outlined.Info,
                                            confirmText = context.getString(R.string.got_it),
                                            dismissText = context.getString(R.string.cancel),
                                        ) { _ ->
                                            Text(text = context.getString(R.string.cloud_upload_part_interval_help))
                                        }
                                    }
                                },
                        )
                    },
                ) {
                    val (state, selectedIndex) = dialogState.select(
                        title = context.getString(R.string.cloud_upload_part_interval),
                        defIndex = currentIntervalIndex,
                        items = intervalDialogItems,
                    )
                    if (state.isConfirm) {
                        context.saveCloudUploadPartIntervalSec(intervalDialogItems[selectedIndex].enum!!)
                    }
                }

                // R2：查看并一键放弃清理本地 filesDir 保留的未完成上传断点与暂存分卷
                var checkpoints by remember { mutableStateOf<List<SnapshotCheckpointStore.Summary>>(emptyList()) }
                suspend fun reloadCheckpoints() {
                    checkpoints = withContext(Dispatchers.IO) {
                        val store = SnapshotCheckpointStore(SnapshotCheckpointStore.defaultRootDir(context.filesDir))
                        runCatching { store.purgeExpired() }
                        runCatching { store.listAll() }.getOrDefault(emptyList())
                    }
                }
                LaunchedEffect(Unit) { reloadCheckpoints() }
                val checkpointSummaryText = if (checkpoints.isEmpty()) {
                    stringResource(id = R.string.upload_checkpoints_empty)
                } else {
                    val totalSize = checkpoints.sumOf { it.localDiskBytes }.toDouble().formatSize()
                    stringResource(id = R.string.upload_checkpoints_summary, checkpoints.size, totalSize)
                }
                Clickable(
                    title = stringResource(id = R.string.upload_checkpoints_title),
                    value = "${stringResource(id = R.string.upload_checkpoints_desc)}\n$checkpointSummaryText",
                ) {
                    scope.launch {
                        reloadCheckpoints()
                        if (checkpoints.isEmpty()) {
                            dialogState.open(
                                initialState = Unit,
                                title = context.getString(R.string.upload_checkpoints_title),
                                confirmText = context.getString(R.string.got_it),
                                dismissText = context.getString(R.string.cancel),
                            ) { _ ->
                                Text(text = context.getString(R.string.upload_checkpoints_dialog_empty))
                            }
                        } else {
                            val listText = checkpoints.joinToString("\n\n") { cp ->
                                val t0 = DateUtil.formatTimestamp(cp.createdAt, "yyyy-MM-dd HH:mm")
                                val sz = cp.localDiskBytes.toDouble().formatSize()
                                context.getString(
                                    R.string.upload_checkpoints_item_line,
                                    cp.packageName,
                                    cp.userId,
                                    cp.dataType,
                                    t0,
                                    cp.uploadedPartsCount,
                                    cp.totalPartsCount,
                                    sz,
                                )
                            }
                            val (state, _) = dialogState.open(
                                initialState = Unit,
                                title = context.getString(R.string.upload_checkpoints_title),
                                confirmText = context.getString(R.string.upload_checkpoints_discard_all),
                                dismissText = context.getString(R.string.cancel),
                            ) { _ ->
                                Text(text = listText)
                            }
                            if (state.isConfirm) {
                                withContext(Dispatchers.IO) {
                                    val store = SnapshotCheckpointStore(SnapshotCheckpointStore.defaultRootDir(context.filesDir))
                                    store.deleteAll()
                                }
                                reloadCheckpoints()
                            }
                        }
                    }
                }

                Switchable(
                    key = KeySnapshotStrict, defValue = false,
                    title = stringResource(R.string.snapshot_strict),
                    checkedText = stringResource(R.string.snapshot_strict_desc),
                )
                val auditResult by context.readSnapshotCheckResult().collectAsStateWithLifecycle(initialValue = "")
                Switchable(
                    key = KeySnapshotWeekly, defValue = false,
                    title = stringResource(R.string.snapshot_weekly),
                    checkedText = stringResource(R.string.snapshot_weekly_desc),
                    desc = auditResult.takeIf { it.isNotBlank() },
                    onCheckedChange = { WorkManagerInitializer.scheduleSnapshotCheck(context, it) },
                )

                val compressionType by context.readCompressionType().collectAsStateWithLifecycle(initialValue = CompressionType.ZSTD)
                // 与「保留历史备份」同一形态：开关控制展开/折叠（默认展开，行为与之前一致）
                val customLevel by context.readCustomCompressionLevel().collectAsStateWithLifecycle(initialValue = true)
                Switchable(
                    key = KeyCustomCompressionLevel,
                    defValue = true,
                    title = stringResource(id = R.string.compression_level),
                    checkedText = stringResource(id = R.string.compression_level_desc),
                )

                AnimatedVisibility(
                    visible = customLevel,
                    enter = expandVertically() + fadeIn(),
                    exit = shrinkVertically() + fadeOut(),
                ) {
                    val level by context.readCompressionLevel().collectAsStateWithLifecycle(initialValue = 1)
                    Slideable(
                        enabled = compressionType != CompressionType.TAR,
                        title = stringResource(id = R.string.compression_level_custom),
                        value = level.toFloat(),
                        valueRange = 1F..22F,
                        steps = 20,
                        desc = remember(level, compressionType) {
                            if (compressionType == CompressionType.TAR) context.getString(R.string.compression_level_tar_disabled)
                            else context.getString(R.string.args_current_level, level)
                        }
                    ) {
                        if (compressionType != CompressionType.TAR) {
                            scope.launch {
                                context.saveCompressionLevel(it.roundToInt())
                            }
                        }
                    }
                }

                // 与「保留历史备份」同一形态：开关控制展开/折叠（默认展开，行为与之前一致）
                val customThreads by context.readCustomCompressionThreads().collectAsStateWithLifecycle(initialValue = true)
                Switchable(
                    key = KeyCustomCompressionThreads,
                    defValue = true,
                    title = stringResource(id = R.string.compression_threads),
                    checkedText = stringResource(id = R.string.compression_threads_desc),
                )

                AnimatedVisibility(
                    visible = customThreads,
                    enter = expandVertically() + fadeIn(),
                    exit = shrinkVertically() + fadeOut(),
                ) {
                    val threads by context.readCompressionThreads().collectAsStateWithLifecycle(initialValue = 2)
                    Slideable(
                        enabled = compressionType != CompressionType.TAR,
                        title = stringResource(id = R.string.compression_threads_custom),
                        value = threads.toFloat(),
                        valueRange = 1F..8F,
                        steps = 6,
                        desc = remember(threads, compressionType) {
                            if (compressionType == CompressionType.TAR) context.getString(R.string.compression_threads_tar_disabled)
                            else context.getString(R.string.args_current_threads, threads)
                        }
                    ) {
                        if (compressionType != CompressionType.TAR) {
                            scope.launch {
                                context.saveCompressionThreads(it.roundToInt())
                            }
                        }
                    }
                }

                val preserveBackups by context.readPreserveBackups().collectAsStateWithLifecycle(initialValue = true)
                Switchable(
                    key = KeyPreserveBackups,
                    defValue = true,
                    title = stringResource(id = R.string.preserve_backups),
                    checkedText = stringResource(id = R.string.preserve_backups_desc),
                    titleTrailingContent = {
                        Icon(
                            imageVector = Icons.Outlined.Info,
                            contentDescription = null,
                            modifier = Modifier
                                .size(SizeTokens.Level16)
                                .clickable {
                                    scope.launch {
                                        dialogState.open(
                                            initialState = Unit,
                                            title = context.getString(R.string.preserve_backups),
                                            icon = Icons.Outlined.Info,
                                            confirmText = context.getString(R.string.got_it),
                                            dismissText = context.getString(R.string.cancel),
                                        ) { _ ->
                                            Text(text = context.getString(R.string.preserve_backups_help))
                                        }
                                    }
                                },
                        )
                    },
                )

                AnimatedVisibility(
                    visible = preserveBackups,
                    enter = expandVertically() + fadeIn(),
                    exit = shrinkVertically() + fadeOut(),
                ) {
                    val maxPreserveCount by context.readMaxPreserveCount().collectAsStateWithLifecycle(initialValue = 3)
                    Slideable(
                        title = stringResource(id = R.string.max_preserve_count),
                        value = maxPreserveCount.toFloat(),
                        valueRange = 1F..10F,
                        steps = 8,
                        desc = remember(maxPreserveCount) { "${context.getString(R.string.args_current_count, maxPreserveCount)}\n${context.getString(R.string.max_preserve_count_desc)}" }
                    ) {
                        scope.launch {
                            context.saveMaxPreserveCount(it.roundToInt())
                        }
                    }
                }

                // 文件备份策略（Phase 2）：三选一取代 Phase 1 的布尔开关，上限只在「复制」时有意义。
                val strategyOptions = stringArrayResource(id = R.array.media_backup_strategy_options)
                val strategyDescs = stringArrayResource(id = R.array.media_backup_strategy_descs)
                val strategyDialogItems by remember(strategyOptions, strategyDescs) {
                    mutableStateOf(strategyOptions.mapIndexed { index, s ->
                        DialogRadioItem(
                            enum = MediaBackupStrategy.fromId(index),
                            title = s,
                            desc = strategyDescs.getOrNull(index),
                        )
                    })
                }
                val mediaBackupStrategy by context.readMediaBackupStrategy()
                    .collectAsStateWithLifecycle(initialValue = MediaBackupStrategy.DEFAULT)
                Selectable(
                    title = stringResource(id = R.string.media_backup_strategy),
                    value = stringResource(id = R.string.media_backup_strategy_desc),
                    current = strategyOptions[mediaBackupStrategy.id],
                ) {
                    val (state, selectedIndex) = dialogState.select(
                        title = context.getString(R.string.media_backup_strategy),
                        defIndex = mediaBackupStrategy.id,
                        items = strategyDialogItems,
                    )
                    if (state.isConfirm) {
                        context.saveMediaBackupStrategy(strategyDialogItems[selectedIndex].enum!!.id)
                    }
                }

                AnimatedVisibility(
                    visible = mediaBackupStrategy == MediaBackupStrategy.COPY,
                    enter = expandVertically() + fadeIn(),
                    exit = shrinkVertically() + fadeOut(),
                ) {
                    val maxPreserveMediaCount by context.readMaxPreserveMediaCount().collectAsStateWithLifecycle(initialValue = 2)
                    Slideable(
                        title = stringResource(id = R.string.max_preserve_media_count),
                        value = maxPreserveMediaCount.toFloat(),
                        valueRange = 1F..5F,
                        steps = 3,
                        desc = remember(maxPreserveMediaCount) { "${context.getString(R.string.args_current_count, maxPreserveMediaCount)}\n${context.getString(R.string.max_preserve_media_count_desc)}" }
                    ) {
                        scope.launch {
                            context.saveMaxPreserveMediaCount(it.roundToInt())
                        }
                    }
                }

                Switchable(
                    key = KeyCloudPkgOnlyDir,
                    defValue = true,
                    title = stringResource(id = R.string.cloud_pkg_only_dir),
                    checkedText = stringResource(id = R.string.cloud_pkg_only_dir_desc),
                    titleTrailingContent = {
                        Icon(
                            imageVector = Icons.Outlined.Info,
                            contentDescription = null,
                            modifier = Modifier
                                .size(SizeTokens.Level16)
                                .clickable {
                                    scope.launch {
                                        dialogState.open(
                                            initialState = Unit,
                                            title = context.getString(R.string.cloud_pkg_only_dir),
                                            icon = Icons.Outlined.Info,
                                            confirmText = context.getString(R.string.got_it),
                                            dismissText = context.getString(R.string.cancel),
                                        ) { _ ->
                                            Text(text = context.getString(R.string.cloud_pkg_only_dir_help))
                                        }
                                    }
                                },
                        )
                    },
                )

                Switchable(
                    key = KeyCheckKeystore,
                    defValue = true,
                    title = stringResource(id = R.string.check_keystore),
                    checkedText = stringResource(id = R.string.check_keystore_desc),
                )
                Switchable(
                    key = KeyBackupItself,
                    defValue = true,
                    title = stringResource(id = R.string.backup_itself),
                    checkedText = stringResource(id = R.string.backup_itself_desc),
                )
                Switchable(
                    key = KeyBackupConfigs,
                    defValue = true,
                    title = stringResource(id = R.string.backup_configs),
                    checkedText = stringResource(id = R.string.backup_configs_desc),
                )
                Switchable(
                    key = KeyCompressionTest,
                    defValue = true,
                    title = stringResource(id = R.string.compression_test),
                    checkedText = stringResource(id = R.string.compression_test_desc),
                )
                /**
                 * Switchable(
                 *     key = KeyCompatibleMode,
                 *     defValue = Build.VERSION.SDK_INT < Build.VERSION_CODES.P,
                 *     title = stringResource(id = R.string.compatible_mode),
                 *     checkedText = stringResource(id = R.string.compatible_mode_desc),
                 * )
                 */
                Switchable(
                    key = KeyFollowSymlinks,
                    defValue = false,
                    title = stringResource(id = R.string.follow_symlinks),
                    checkedText = stringResource(id = R.string.follow_symlinks_desc),
                )
            }
            InnerBottomSpacer(innerPadding = it)
        }
    }
}
