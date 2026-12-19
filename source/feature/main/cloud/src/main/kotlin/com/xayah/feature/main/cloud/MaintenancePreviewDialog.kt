package com.xayah.feature.main.cloud

import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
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
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.text.input.KeyboardType
import androidx.compose.ui.unit.dp
import androidx.compose.ui.window.DialogProperties

@ExperimentalMaterial3Api
@Composable
internal fun MaintenancePreviewDialog(
    accountName: String,
    remote: String,
    isProcessing: Boolean,
    report: String?,
    savedPath: String?,
    rebasePlanId: String?,
    onRebase: (String) -> Unit,
    onDismiss: () -> Unit,
    onPreview: (packageName: String, userId: Int, keepLatest: Int?) -> Unit,
    onReset: () -> Unit,
) {
    var packageName by rememberSaveable(accountName) { mutableStateOf("") }
    var userId by rememberSaveable(accountName) { mutableStateOf("0") }
    var keepLatest by rememberSaveable(accountName) { mutableStateOf("") }
    var confirmation by rememberSaveable(rebasePlanId) { mutableStateOf(0) }
    var confirmationText by rememberSaveable(rebasePlanId) { mutableStateOf("") }
    val validPackage = packageName.trim().matches(Regex("[A-Za-z][A-Za-z0-9_]*(\\.[A-Za-z][A-Za-z0-9_]*)*"))
    val parsedUser = userId.toIntOrNull()?.takeIf { it >= 0 }
    val parsedKeep = keepLatest.toIntOrNull()?.takeIf { it > 0 }
    val validKeep = keepLatest.isBlank() || parsedKeep != null

    AlertDialog(
        onDismissRequest = { if (!isProcessing) onDismiss() },
        properties = DialogProperties(dismissOnBackPress = !isProcessing, dismissOnClickOutside = !isProcessing),
        title = {
            Text(stringResource(if (report == null) R.string.maintenance_preview_title else R.string.maintenance_preview_result))
        },
        text = {
            Column(
                modifier = Modifier
                    .fillMaxWidth()
                    .heightIn(max = 440.dp)
                    .verticalScroll(rememberScrollState()),
                verticalArrangement = Arrangement.spacedBy(12.dp),
            ) {
                Text(stringResource(R.string.maintenance_preview_warning))
                Text(stringResource(R.string.maintenance_preview_account, accountName, remote))
                if (report != null) {
                    SelectionContainer { Text(report) }
                    savedPath?.let { Text(stringResource(R.string.maintenance_preview_saved, it)) }
                    if (rebasePlanId != null) TextButton(enabled = !isProcessing, onClick = { confirmation = 1 }) {
                        Text("实验：手动逻辑 rebase / 事务恢复")
                    }
                } else {
                    OutlinedTextField(
                        modifier = Modifier.fillMaxWidth(),
                        value = packageName,
                        onValueChange = { packageName = it },
                        enabled = !isProcessing,
                        singleLine = true,
                        label = { Text(stringResource(R.string.maintenance_preview_package)) },
                        isError = packageName.isNotBlank() && !validPackage,
                        supportingText = { Text(stringResource(R.string.maintenance_preview_package_hint)) },
                    )
                    OutlinedTextField(
                        modifier = Modifier.fillMaxWidth(),
                        value = userId,
                        onValueChange = { userId = it },
                        enabled = !isProcessing,
                        singleLine = true,
                        keyboardOptions = KeyboardOptions(keyboardType = KeyboardType.Number),
                        label = { Text(stringResource(R.string.maintenance_preview_user)) },
                        isError = parsedUser == null,
                        supportingText = { Text(stringResource(R.string.maintenance_preview_user_hint)) },
                    )
                    OutlinedTextField(
                        modifier = Modifier.fillMaxWidth(),
                        value = keepLatest,
                        onValueChange = { keepLatest = it },
                        enabled = !isProcessing,
                        singleLine = true,
                        keyboardOptions = KeyboardOptions(keyboardType = KeyboardType.Number),
                        label = { Text(stringResource(R.string.maintenance_preview_keep)) },
                        isError = !validKeep,
                        supportingText = { Text(stringResource(R.string.maintenance_preview_keep_hint)) },
                    )
                    if (isProcessing) {
                        CircularProgressIndicator()
                        Text(stringResource(R.string.maintenance_preview_running))
                    }
                }
            }
        },
        confirmButton = {
            TextButton(
                enabled = !isProcessing && (report != null || (validPackage && parsedUser != null && validKeep)),
                onClick = {
                    if (report != null) onReset()
                    else onPreview(packageName.trim(), parsedUser!!, parsedKeep)
                },
            ) {
                Text(stringResource(if (report == null) R.string.maintenance_preview_generate else R.string.maintenance_preview_again))
            }
        },
        dismissButton = {
            TextButton(enabled = !isProcessing, onClick = onDismiss) {
                Text(stringResource(R.string.maintenance_preview_close))
            }
        },
    )
    if (confirmation > 0 && rebasePlanId != null) AlertDialog(
        onDismissRequest = { confirmation = 0 },
        title = { Text(if (confirmation == 1) "实验功能提示" else "二次确认") },
        text = {
            Column(verticalArrangement = Arrangement.spacedBy(12.dp)) {
                Text("只对本机隔离测试目录执行。逻辑合并只写清单、成员目录、校验与head；事务恢复只复原旧head。旧链保留，GC及真实目录执行继续锁定。")
                Text("计划 ID：$rebasePlanId")
                if (confirmation == 2) OutlinedTextField(value = confirmationText, onValueChange = { confirmationText = it },
                    singleLine = true, label = { Text("输入计划 ID 最后 8 位") })
            }
        },
        confirmButton = {
            TextButton(enabled = confirmation == 1 || confirmationText == rebasePlanId.takeLast(8), onClick = {
                if (confirmation == 1) confirmation = 2 else { confirmation = 0; onRebase(rebasePlanId) }
            }) { Text(if (confirmation == 1) "继续二次确认" else "执行此计划") }
        },
        dismissButton = { TextButton(onClick = { confirmation = 0 }) { Text("取消") } },
    )
}
