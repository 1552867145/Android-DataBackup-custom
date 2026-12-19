package com.xayah.core.work.workers

import android.content.Context
import androidx.hilt.work.HiltWorker
import androidx.work.CoroutineWorker
import androidx.work.WorkerParameters
import com.xayah.core.data.repository.CloudRepository
import com.xayah.core.datastore.readSnapshotWeekly
import com.xayah.core.datastore.saveSnapshotCheckResult
import com.xayah.core.util.NotificationUtil
import com.xayah.core.work.R
import dagger.assisted.Assisted
import dagger.assisted.AssistedInject
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.withContext
import java.text.DateFormat
import java.util.Date

@HiltWorker
internal class SnapshotCheckWorker @AssistedInject constructor(
    @Assisted private val context: Context,
    @Assisted params: WorkerParameters,
    private val repository: CloudRepository,
) : CoroutineWorker(context, params) {
    private suspend fun record(message: String) {
        context.saveSnapshotCheckResult("${DateFormat.getDateTimeInstance().format(Date())}  $message")
    }

    override suspend fun doWork(): Result = withContext(Dispatchers.IO) {
        if (!context.readSnapshotWeekly().first()) return@withContext Result.success()
        try {
            setForegroundSafely(NotificationUtil.createForegroundInfo(
                context, NotificationUtil.getProgressNotificationBuilder(context),
                context.getString(R.string.snapshot_weekly), "", indeterminate = true,
            ))
            val job = coroutineContext
            val checked = repository.verifyWebDavSnapshots { job.ensureActive() }
            job.ensureActive()
            record(context.getString(R.string.snapshot_ok, checked.toString()))
            Result.success()
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            record(context.getString(R.string.snapshot_failed) + " " + e.javaClass.simpleName)
            Result.failure()
        }
    }
}
