package com.xayah.feature.main.cloud

import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.text.KeyboardOptions
import androidx.compose.foundation.text.selection.SelectionContainer
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.RadioButton
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.text.input.KeyboardType
import androidx.compose.ui.unit.dp
import androidx.compose.ui.window.DialogProperties
import com.xayah.core.util.PackageGcCoordinator

/** Manual only. The executable plan ID is supplied only after the backend isolation gate passes. */
@ExperimentalMaterial3Api
@Composable
internal fun GcMaintenanceDialog(
    accountName: String,
    remote: String,
    isProcessing: Boolean,
    report: String?,
    savedPath: String?,
    planId: String?,
    planAction: String?,
    onExecute: (String) -> Unit,
    onDismiss: () -> Unit,
    onReset: () -> Unit,
    onPreview: (String, Int, Int?, Long, Set<String>, Set<String>, PackageGcCoordinator.Action) -> Unit,
) {
    var packageName by rememberSaveable(accountName) { mutableStateOf("") }
    var userId by rememberSaveable(accountName) { mutableStateOf("0") }
    var keepLatest by rememberSaveable(accountName) { mutableStateOf("") }
    var graceDays by rememberSaveable(accountName) { mutableStateOf("7") }
    var protectedIds by rememberSaveable(accountName) { mutableStateOf("") }
    var protectedVersions by rememberSaveable(accountName) { mutableStateOf("") }
    var selectedAction by rememberSaveable(accountName) { mutableStateOf(PackageGcCoordinator.Action.QUARANTINE.name) }
    var confirmation by rememberSaveable(planId) { mutableStateOf(0) }
    var confirmationText by rememberSaveable(planId) { mutableStateOf("") }
    val validPackage = packageName.trim().matches(Regex("[A-Za-z][A-Za-z0-9_]*(\\.[A-Za-z][A-Za-z0-9_]*)*"))
    val parsedUser = userId.toIntOrNull()?.takeIf { it >= 0 }
    val parsedKeep = keepLatest.toIntOrNull()?.takeIf { it > 0 }
    val parsedGrace = graceDays.toLongOrNull()?.takeIf { it > 0 && it <= Long.MAX_VALUE / 86_400_000L }
    val ids = protectedIds.split(',', '\n').map(String::trim).filter(String::isNotEmpty).toSet()
    val versions = protectedVersions.split(',', '\n').map(String::trim).filter(String::isNotEmpty).toSet()
    val validIds = ids.all { it !in setOf(".", "..") && it.matches(Regex("[A-Za-z0-9._-]{1,128}")) }
    val validVersions = versions.all { it.none { c -> c.code < 32 || c == '\\' } && !it.startsWith('/') && !it.endsWith('/') }
    val validForm = validPackage && parsedUser != null && (keepLatest.isBlank() || parsedKeep != null) && parsedGrace != null && validIds && validVersions

    AlertDialog(
        onDismissRequest = { if (!isProcessing) onDismiss() },
        properties = DialogProperties(dismissOnBackPress = !isProcessing, dismissOnClickOutside = !isProcessing),
        title = { Text(if (report == null) "GC 只读预览（实验）" else "GC 计划与结果") },
        text = {
            Column(Modifier.fillMaxWidth().heightIn(max = 440.dp).verticalScroll(rememberScrollState()),
                verticalArrangement = Arrangement.spacedBy(12.dp)) {
                Text("GC 默认关闭，只能手动触发。预览只读清单、head 和目录列表，不下载备份对象，不上传、移动或删除云端对象。真实目录执行继续锁定。")
                Text("账号：$accountName\n远端目录：$remote")
                if (report != null) {
                    SelectionContainer { Text(report) }
                    savedPath?.let { Text("本机计划文件：$it") }
                    if (planId != null) TextButton(enabled = !isProcessing, onClick = { confirmation = 1 }) {
                        Text(if (planAction == PackageGcCoordinator.Action.SWEEP.name) "实验：执行过期永久删除计划" else "实验：执行退役与原地隔离计划")
                    }
                } else {
                    OutlinedTextField(packageName, { packageName = it }, Modifier.fillMaxWidth(), enabled = !isProcessing,
                        singleLine = true, label = { Text("应用包名") }, isError = packageName.isNotBlank() && !validPackage)
                    OutlinedTextField(userId, { userId = it }, Modifier.fillMaxWidth(), enabled = !isProcessing,
                        singleLine = true, label = { Text("用户 ID") }, keyboardOptions = KeyboardOptions(keyboardType = KeyboardType.Number), isError = parsedUser == null)
                    OutlinedTextField(keepLatest, { keepLatest = it }, Modifier.fillMaxWidth(), enabled = !isProcessing,
                        singleLine = true, label = { Text("保留最近 N 个快照（留空保守保留）") },
                        keyboardOptions = KeyboardOptions(keyboardType = KeyboardType.Number), isError = keepLatest.isNotBlank() && parsedKeep == null,
                        supportingText = { Text("全部保护版本和当前 head 始终保留；退役要在计划中核对并二次确认。") })
                    OutlinedTextField(graceDays, { graceDays = it }, Modifier.fillMaxWidth(), enabled = !isProcessing,
                        singleLine = true, label = { Text("隔离宽限期（天）") }, keyboardOptions = KeyboardOptions(keyboardType = KeyboardType.Number),
                        isError = parsedGrace == null, supportingText = { Text("原地标记，宽限期内对象留在原位置。过期后仍须另建只读计划并手动确认。") })
                    OutlinedTextField(protectedIds, { protectedIds = it }, Modifier.fillMaxWidth(), enabled = !isProcessing,
                        label = { Text("保护快照 ID（逗号分隔，可留空）") }, isError = !validIds,
                        supportingText = { Text("重新保护已退役快照可撤销对应退役和隔离标记；保护信息会保存。") })
                    OutlinedTextField(protectedVersions, { protectedVersions = it }, Modifier.fillMaxWidth(), enabled = !isProcessing,
                        label = { Text("保护版本目录（逗号分隔，可留空）") }, isError = !validVersions)
                    Row {
                        RadioButton(selectedAction == PackageGcCoordinator.Action.QUARANTINE.name,
                            onClick = { selectedAction = PackageGcCoordinator.Action.QUARANTINE.name }, enabled = !isProcessing)
                        Text("退役与原地隔离")
                    }
                    Row {
                        RadioButton(selectedAction == PackageGcCoordinator.Action.SWEEP.name,
                            onClick = { selectedAction = PackageGcCoordinator.Action.SWEEP.name }, enabled = !isProcessing)
                        Text("过期后永久删除")
                    }
                }
                if (isProcessing) { CircularProgressIndicator(); Text("正在核对引用图与维护记录，请稍候。") }
            }
        },
        confirmButton = {
            TextButton(enabled = !isProcessing && (report != null || validForm), onClick = {
                if (report != null) onReset() else onPreview(packageName.trim(), parsedUser!!, parsedKeep,
                    parsedGrace!! * 86_400_000L, ids, versions, PackageGcCoordinator.Action.valueOf(selectedAction))
            }) { Text(if (report == null) "生成只读 GC 计划" else "重新预览") }
        },
        dismissButton = { TextButton(enabled = !isProcessing, onClick = onDismiss) { Text("关闭") } },
    )
    if (confirmation > 0 && planId != null) AlertDialog(
        onDismissRequest = { confirmation = 0 },
        title = { Text(if (confirmation == 1) "实验功能提示" else "GC 二次确认") },
        text = {
            Column(verticalArrangement = Arrangement.spacedBy(12.dp)) {
                Text(if (planAction == PackageGcCoordinator.Action.SWEEP.name)
                    "仅对已核验的本机隔离测试目录执行。永久删除只限既有隔离标记已过期、完整引用图和逐项状态复核通过的对象；删除无法撤销。真实目录继续锁定。"
                else "仅对已核验的本机隔离测试目录执行。请核对拟退役快照、历史版本、保护版本和候选对象。此次只保存逻辑退役与原地隔离记录，不移动或复制备份对象；重新预览检测到恢复引用后取消标记，旧计划不得继续执行。真实目录继续锁定。")
                Text("计划 ID：$planId")
                if (confirmation == 2) OutlinedTextField(confirmationText, { confirmationText = it },
                    singleLine = true, label = { Text("输入计划 ID 最后 8 位") })
            }
        },
        confirmButton = {
            TextButton(enabled = confirmation == 1 || confirmationText == planId.takeLast(8), onClick = {
                if (confirmation == 1) confirmation = 2 else { confirmation = 0; onExecute(planId) }
            }) { Text(if (confirmation == 1) "继续二次确认" else "执行此 GC 计划") }
        },
        dismissButton = { TextButton(onClick = { confirmation = 0 }) { Text("取消") } },
    )
}
