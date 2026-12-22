package com.xayah.core.data.repository

import android.content.Context
import com.xayah.core.database.dao.PackageDao
import com.xayah.core.database.dao.TaskDao
import com.xayah.core.datastore.ConstantUtil
import com.xayah.core.model.OpType
import com.xayah.core.model.ProcessingType
import com.xayah.core.model.TaskType
import com.xayah.core.model.database.PackageEntity
import com.xayah.core.rootservice.service.RemoteRootService
import com.xayah.core.util.localBackupSaveDir
import dagger.hilt.android.qualifiers.ApplicationContext
import javax.inject.Inject

class TaskRepository @Inject constructor(
    @ApplicationContext private val context: Context,
    private val rootService: RemoteRootService,
    private val packageDao: PackageDao,
    private val taskDao: TaskDao,
) {
    fun queryTaskFlow(id: Long) = taskDao.queryTaskFlow(id)
    fun queryTasksFlow() = taskDao.queryTasksFlow()

    /** 是否有任务正在处理（定时备份用：与手动备份串行，避免并发写归档）。 */
    suspend fun hasProcessingTask(): Boolean = taskDao.countProcessing() > 0

    /** 冷启动清理残留的「处理中」尸体任务（进程死亡后不可能仍在备份）。 */
    suspend fun clearStaleProcessing() = taskDao.clearProcessing()

    /** 异常中断兜底：将指定任务标记为非处理中，避免后续定时计划被永久阻塞。 */
    suspend fun markTaskNotProcessing(taskId: Long) = taskDao.clearProcessing(taskId)

    fun queryProcessingInfoFlow(taskId: Long, type: ProcessingType) = taskDao.queryProcessingInfoFlow(taskId, type)
    fun queryProcessingInfoFlow(taskId: Long) = taskDao.queryProcessingInfoFlow(taskId)
    fun queryPackageFlow(taskId: Long) = taskDao.queryPackageFlow(taskId)
    fun queryMediaFlow(taskId: Long) = taskDao.queryMediaFlow(taskId)

    suspend fun getRawBytes(taskType: TaskType): Double = when (taskType) {
        TaskType.PACKAGE -> calculatePackageRawBytes(packageDao.queryActivated(OpType.BACKUP))
        TaskType.MEDIA -> 0.0
    }

    /** 基于显式应用集合计算原始字节数（定时计划等显式范围任务不读取全局勾选状态）。 */
    fun getRawBytes(packages: List<PackageEntity>): Double = calculatePackageRawBytes(packages)

    companion object {
        fun calculatePackageRawBytes(packages: List<PackageEntity>): Double {
            var total = 0.0
            packages.forEach {
                if (it.apkSelected) total += it.dataStats.apkBytes
                if (it.userSelected) total += it.dataStats.userBytes
                if (it.userDeSelected) total += it.dataStats.userDeBytes
                if (it.dataSelected) total += it.dataStats.dataBytes
                if (it.obbSelected) total += it.dataStats.obbBytes
                if (it.mediaSelected) total += it.dataStats.mediaBytes
            }
            return total
        }
    }

    suspend fun getAvailableBytes(opType: OpType, backupPath: String? = null): Double = run {
        var total = 0.0
        total += when (opType) {
            OpType.BACKUP -> {
                rootService.readStatFs(backupPath ?: context.localBackupSaveDir()).availableBytes.toDouble()
            }

            OpType.RESTORE -> {
                rootService.readStatFs(ConstantUtil.DEFAULT_PATH_PARENT).availableBytes.toDouble()
            }
        }
        total
    }

    suspend fun getTotalBytes(opType: OpType, backupPath: String? = null): Double = run {
        var total = 0.0
        total += when (opType) {
            OpType.BACKUP -> {
                rootService.readStatFs(backupPath ?: context.localBackupSaveDir()).totalBytes.toDouble()
            }

            OpType.RESTORE -> {
                rootService.readStatFs(ConstantUtil.DEFAULT_PATH_PARENT).totalBytes.toDouble()
            }
        }
        total
    }
}
