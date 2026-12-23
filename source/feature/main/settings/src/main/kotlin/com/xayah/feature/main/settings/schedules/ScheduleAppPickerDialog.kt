package com.xayah.feature.main.settings.schedules

import android.content.pm.ApplicationInfo
import android.os.Build
import android.view.ViewGroup
import android.view.WindowManager
import androidx.compose.foundation.ExperimentalFoundationApi
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.WindowInsets
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.safeDrawing
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.rounded.Check
import androidx.compose.material.icons.rounded.Checklist
import androidx.compose.material.icons.rounded.FilterList
import androidx.compose.material3.Badge
import androidx.compose.material3.BadgedBox
import androidx.compose.material3.Checkbox
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.ExtendedFloatingActionButton
import androidx.compose.material3.Icon
import androidx.compose.material3.PrimaryScrollableTabRow
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Surface
import androidx.compose.material3.Tab
import androidx.compose.material3.TabRowDefaults
import androidx.compose.material3.Text
import androidx.compose.material3.TopAppBarDefaults
import androidx.compose.runtime.Composable
import androidx.compose.runtime.SideEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.platform.LocalDensity
import androidx.compose.ui.platform.LocalLayoutDirection
import androidx.compose.ui.platform.LocalView
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.LayoutDirection
import androidx.compose.ui.unit.dp
import androidx.compose.ui.window.Dialog
import androidx.compose.ui.window.DialogProperties
import androidx.compose.ui.window.DialogWindowProvider
import androidx.core.view.WindowCompat
import com.xayah.core.model.SchedulePackageSelector
import com.xayah.core.model.UserInfo
import com.xayah.core.model.database.PackageEntity
import com.xayah.core.ui.R
import com.xayah.core.ui.component.Divider
import com.xayah.core.ui.component.IconButton
import com.xayah.core.ui.component.PackageIconImage
import com.xayah.core.ui.component.SearchBar
import com.xayah.core.ui.component.SecondaryTopBar
import com.xayah.core.ui.component.paddingHorizontal
import com.xayah.core.ui.component.paddingVertical
import com.xayah.core.ui.theme.ThemedColorSchemeKeyTokens
import com.xayah.core.ui.theme.value
import com.xayah.core.ui.token.SizeTokens

internal fun mergeSchedulePickerUsers(
    systemUsers: List<UserInfo>,
    backupApps: List<PackageEntity>,
): List<UserInfo> {
    val byId = LinkedHashMap<Int, UserInfo>()
    systemUsers.forEach { byId[it.id] = it }
    backupApps.map { it.userId }.distinct().sorted().forEach { userId ->
        byId.putIfAbsent(
            userId,
            UserInfo(
                id = userId,
                name = when (userId) {
                    0 -> "Owner"
                    999 -> "XSpace"
                    else -> "User $userId"
                },
            ),
        )
    }
    return byId.values.sortedBy { it.id }
}

internal fun isScheduleAppSelected(
    app: PackageEntity,
    selectedKeys: Set<String>,
): Boolean {
    val key = SchedulePackageSelector.keyOf(app.packageName, app.userId)
    return key in selectedKeys || app.packageName in selectedKeys
}

internal fun toggleScheduleAppSelection(
    selectedKeys: Set<String>,
    app: PackageEntity,
    select: Boolean,
): Set<String> {
    val key = SchedulePackageSelector.keyOf(app.packageName, app.userId)
    return if (select) {
        selectedKeys + key
    } else {
        selectedKeys - key - app.packageName
    }
}

internal fun toggleAllScheduleAppsSelection(
    selectedKeys: Set<String>,
    visibleApps: List<PackageEntity>,
): Set<String> {
    if (visibleApps.isEmpty()) return selectedKeys
    val allSelected = visibleApps.all { isScheduleAppSelected(it, selectedKeys) }
    var next = selectedKeys
    visibleApps.forEach { app ->
        next = toggleScheduleAppSelection(next, app, select = !allSelected)
    }
    return next
}

internal fun filterSchedulePickerApps(
    apps: List<PackageEntity>,
    userId: Int?,
    query: String,
    showSystemApps: Boolean,
): List<PackageEntity> {
    val q = query.trim().lowercase()
    return apps.filter { app ->
        (userId == null || app.userId == userId) &&
            (showSystemApps || (app.packageInfo.flags and ApplicationInfo.FLAG_SYSTEM) == 0) &&
            (q.isEmpty() ||
                app.packageInfo.label.lowercase().contains(q) ||
                app.packageName.lowercase().contains(q))
    }
}

internal data class PickerSafeAreaPadding(
    val extraTopDp: Float,
    val extraBottomDp: Float,
    val extraEndDp: Float,
)

internal fun computePickerSafeAreaPadding(
    dialogSafeTopDp: Float,
    hostSafeTopDp: Float,
    dialogSafeBottomDp: Float,
    hostSafeBottomDp: Float,
    dialogSafeEndDp: Float,
    hostSafeEndDp: Float,
    minBottomMarginDp: Float = 16f,
    minEndMarginDp: Float = 8f,
): PickerSafeAreaPadding {
    val missingTop = (hostSafeTopDp - dialogSafeTopDp).coerceAtLeast(0f)
    val missingBottom = (hostSafeBottomDp - dialogSafeBottomDp).coerceAtLeast(0f)
    val extraEnd = maxOf(dialogSafeEndDp, hostSafeEndDp) + minEndMarginDp
    return PickerSafeAreaPadding(
        extraTopDp = missingTop,
        extraBottomDp = missingBottom + minBottomMarginDp,
        extraEndDp = extraEnd,
    )
}

@OptIn(ExperimentalFoundationApi::class, ExperimentalMaterial3Api::class)
@Composable
internal fun ScheduleAppPickerDialog(
    users: List<UserInfo>,
    backupApps: List<PackageEntity>,
    initialSelected: Set<String>,
    onDismiss: () -> Unit,
    onConfirm: (Set<String>) -> Unit,
) {
    val density = LocalDensity.current
    val layoutDirection = LocalLayoutDirection.current
    val isRtl = layoutDirection == LayoutDirection.Rtl
    val hostSafeDrawing = WindowInsets.safeDrawing
    val hostSafeTopDp = with(density) { hostSafeDrawing.getTop(this).toDp().value }
    val hostSafeBottomDp = with(density) { hostSafeDrawing.getBottom(this).toDp().value }
    val hostSafeEndDp = with(density) {
        (if (isRtl) hostSafeDrawing.getLeft(this, layoutDirection) else hostSafeDrawing.getRight(this, layoutDirection)).toDp().value
    }

    val mergedUsers = remember(users, backupApps) { mergeSchedulePickerUsers(users, backupApps) }
    var draft by remember(initialSelected) { mutableStateOf(initialSelected) }
    var selectedTabIndex by rememberSaveable { mutableIntStateOf(0) }
    var searchQuery by rememberSaveable { mutableStateOf("") }
    var showSystemApps by rememberSaveable { mutableStateOf(false) }

    val safeTabIndex = if (mergedUsers.isNotEmpty()) selectedTabIndex.coerceIn(0, mergedUsers.lastIndex) else 0
    val activeUserId = mergedUsers.getOrNull(safeTabIndex)?.id

    val visibleApps = remember(backupApps, activeUserId, searchQuery, showSystemApps) {
        filterSchedulePickerApps(
            apps = backupApps,
            userId = activeUserId,
            query = searchQuery,
            showSystemApps = showSystemApps,
        )
    }

    val perUserCounts = remember(backupApps, draft, showSystemApps) {
        val map = mutableMapOf<Int, Int>()
        mergedUsers.forEach { user ->
            val userApps = backupApps.filter {
                it.userId == user.id && (showSystemApps || (it.packageInfo.flags and ApplicationInfo.FLAG_SYSTEM) == 0)
            }
            val selectedInUser = userApps.count { isScheduleAppSelected(it, draft) }
            map[user.id] = if (selectedInUser > 0) selectedInUser else userApps.size
        }
        map
    }

    val selectedCount = remember(backupApps, draft) {
        backupApps.count { isScheduleAppSelected(it, draft) }
    }

    Dialog(
        onDismissRequest = onDismiss,
        properties = DialogProperties(
            usePlatformDefaultWidth = false,
            decorFitsSystemWindows = false,
        ),
    ) {
        val dialogWindow = (LocalView.current.parent as? DialogWindowProvider)?.window
        SideEffect {
            dialogWindow?.let { window ->
                WindowCompat.setDecorFitsSystemWindows(window, false)
                window.setLayout(
                    ViewGroup.LayoutParams.MATCH_PARENT,
                    ViewGroup.LayoutParams.MATCH_PARENT,
                )
                window.setDimAmount(0f)
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
                    window.attributes = window.attributes.apply {
                        layoutInDisplayCutoutMode = WindowManager.LayoutParams.LAYOUT_IN_DISPLAY_CUTOUT_MODE_ALWAYS
                    }
                } else if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
                    window.attributes = window.attributes.apply {
                        layoutInDisplayCutoutMode = WindowManager.LayoutParams.LAYOUT_IN_DISPLAY_CUTOUT_MODE_SHORT_EDGES
                    }
                }
            }
        }

        val dialogSafeDrawing = WindowInsets.safeDrawing
        val dialogSafeTopDp = with(density) { dialogSafeDrawing.getTop(this).toDp().value }
        val dialogSafeBottomDp = with(density) { dialogSafeDrawing.getBottom(this).toDp().value }
        val dialogSafeEndDp = with(density) {
            (if (isRtl) dialogSafeDrawing.getLeft(this, layoutDirection) else dialogSafeDrawing.getRight(this, layoutDirection)).toDp().value
        }
        val safePadding = computePickerSafeAreaPadding(
            dialogSafeTopDp = dialogSafeTopDp,
            hostSafeTopDp = hostSafeTopDp,
            dialogSafeBottomDp = dialogSafeBottomDp,
            hostSafeBottomDp = hostSafeBottomDp,
            dialogSafeEndDp = dialogSafeEndDp,
            hostSafeEndDp = hostSafeEndDp,
        )

        Surface(modifier = Modifier.fillMaxSize()) {
            Scaffold(
                modifier = Modifier.fillMaxSize(),
                contentWindowInsets = WindowInsets.safeDrawing,
                topBar = {
                    Column(modifier = Modifier.padding(top = safePadding.extraTopDp.dp)) {
                        SecondaryTopBar(
                            scrollBehavior = TopAppBarDefaults.pinnedScrollBehavior(),
                            title = "选择定时备份应用",
                            subtitle = "($selectedCount/${backupApps.size})",
                            onBackClick = onDismiss,
                            actions = {
                                IconButton(
                                    icon = Icons.Rounded.FilterList,
                                    onClick = { showSystemApps = !showSystemApps },
                                )
                                IconButton(
                                    icon = Icons.Rounded.Checklist,
                                    onClick = {
                                        draft = toggleAllScheduleAppsSelection(draft, visibleApps)
                                    },
                                )
                            },
                        )

                        SearchBar(
                            modifier = Modifier
                                .paddingHorizontal(SizeTokens.Level16)
                                .paddingVertical(SizeTokens.Level8),
                            enabled = true,
                            placeholder = "搜索应用名或包名",
                            onTextChange = { searchQuery = it },
                        )

                        if (mergedUsers.isNotEmpty()) {
                            PrimaryScrollableTabRow(
                                selectedTabIndex = safeTabIndex,
                                edgePadding = SizeTokens.Level0,
                                indicator = {
                                    TabRowDefaults.PrimaryIndicator(
                                        Modifier.tabIndicatorOffset(safeTabIndex, matchContentSize = true),
                                        shape = CircleShape,
                                    )
                                },
                                divider = { Divider(modifier = Modifier.fillMaxWidth()) },
                            ) {
                                mergedUsers.forEachIndexed { index, user ->
                                    Tab(
                                        selected = safeTabIndex == index,
                                        onClick = { selectedTabIndex = index },
                                        text = {
                                            BadgedBox(
                                                modifier = Modifier.fillMaxSize(),
                                                badge = {
                                                    val count = perUserCounts[user.id]
                                                    if (count != null) {
                                                        Badge { Text(text = count.toString()) }
                                                    }
                                                },
                                            ) {
                                                Text(
                                                    text = "${user.name} (${user.id})",
                                                    maxLines = 2,
                                                    overflow = TextOverflow.Ellipsis,
                                                )
                                            }
                                        },
                                    )
                                }
                            }
                        } else {
                            Divider(modifier = Modifier.fillMaxWidth())
                        }
                    }
                },
                floatingActionButton = {
                    ExtendedFloatingActionButton(
                        modifier = Modifier.padding(
                            bottom = safePadding.extraBottomDp.dp,
                            end = safePadding.extraEndDp.dp,
                        ),
                        onClick = { onConfirm(SchedulePackageSelector.normalize(draft).toSet()) },
                        icon = { Icon(imageVector = Icons.Rounded.Check, contentDescription = null) },
                        text = { Text(text = "${stringResource(id = R.string.confirm)} ($selectedCount)") },
                    )
                },
            ) { innerPadding ->
                if (visibleApps.isEmpty()) {
                    Box(
                        modifier = Modifier
                            .fillMaxSize()
                            .padding(innerPadding)
                            .padding(SizeTokens.Level24),
                        contentAlignment = Alignment.Center,
                    ) {
                        Text(
                            text = if (backupApps.isEmpty()) {
                                "暂无已扫描的备份应用，请先在应用列表刷新。"
                            } else {
                                "当前分区/搜索条件下没有匹配的应用"
                            },
                            color = ThemedColorSchemeKeyTokens.Outline.value,
                        )
                    }
                } else {
                    LazyColumn(
                        modifier = Modifier
                            .fillMaxSize()
                            .padding(innerPadding),
                        verticalArrangement = Arrangement.spacedBy(SizeTokens.Level4),
                    ) {
                        items(visibleApps, key = { "${it.packageName}@${it.userId}" }) { app ->
                            val checked = isScheduleAppSelected(app, draft)
                            Row(
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .clickable {
                                        draft = toggleScheduleAppSelection(draft, app, select = !checked)
                                    }
                                    .padding(horizontal = SizeTokens.Level16, vertical = SizeTokens.Level8),
                                verticalAlignment = Alignment.CenterVertically,
                                horizontalArrangement = Arrangement.spacedBy(SizeTokens.Level12),
                            ) {
                                PackageIconImage(
                                    packageName = app.packageName,
                                    size = SizeTokens.Level32,
                                )
                                Column(modifier = Modifier.weight(1f)) {
                                    Text(
                                        text = app.packageInfo.label,
                                        fontWeight = FontWeight.Medium,
                                        maxLines = 1,
                                        overflow = TextOverflow.Ellipsis,
                                    )
                                    Text(
                                        text = app.packageName,
                                        color = ThemedColorSchemeKeyTokens.Outline.value,
                                        maxLines = 1,
                                        overflow = TextOverflow.Ellipsis,
                                    )
                                }
                                Checkbox(
                                    checked = checked,
                                    onCheckedChange = { isChecked ->
                                        draft = toggleScheduleAppSelection(draft, app, select = isChecked)
                                    },
                                )
                            }
                        }
                        item {
                            Spacer(modifier = Modifier.height(96.dp + safePadding.extraBottomDp.dp))
                        }
                    }
                }
            }
        }
    }
}
