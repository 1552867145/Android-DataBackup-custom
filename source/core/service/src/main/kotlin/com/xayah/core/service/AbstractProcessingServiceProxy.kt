package com.xayah.core.service

import android.content.ComponentName
import android.content.Context
import android.content.Intent
import android.content.ServiceConnection
import android.os.IBinder
import android.os.RemoteException
import com.xayah.core.util.NotificationUtil
import com.xayah.core.util.withMainContext
import com.xayah.core.util.withLog
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException
import kotlin.coroutines.suspendCoroutine

abstract class AbstractProcessingServiceProxy {
    private var mBinder: IBinder? = null
    private var mService: AbstractProcessingService? = null
    private var mConnection: ServiceConnection? = null
    abstract val context: Context
    abstract val intent: Intent

    private suspend fun bindService(): AbstractProcessingService = suspendCoroutine { continuation ->
        if (mService == null) {
            mConnection = object : ServiceConnection {
                override fun onServiceConnected(name: ComponentName, service: IBinder) {
                    mBinder = service

                    mService = (mBinder as AbstractProcessingService.OperationLocalBinder).getService()
                    continuation.resume(mService!!)
                }

                override fun onServiceDisconnected(name: ComponentName) {
                    mBinder = null
                    mService = null
                    mConnection = null
                    val msg = "Service disconnected."
                    continuation.resumeWithException(RemoteException(msg))
                }

                override fun onBindingDied(name: ComponentName) {
                    mBinder = null
                    mService = null
                    mConnection = null
                    val msg = "Binding died."
                    continuation.resumeWithException(RemoteException(msg))
                }

                override fun onNullBinding(name: ComponentName) {
                    mBinder = null
                    mService = null
                    mConnection = null
                    val msg = "Null binding."
                    continuation.resumeWithException(RemoteException(msg))
                }
            }
            context.bindService(intent, mConnection!!, Context.BIND_AUTO_CREATE)
        } else {
            mService
        }
    }

    /**
     * Destroy the service.
     */
    fun destroyService(clearNotification: Boolean = false, stopService: Boolean = true) {
        val connection = mConnection
        val service = mService
        mBinder = null
        mService = null
        mConnection = null
        if (clearNotification) runCatching { NotificationUtil.cancel(context) }.withLog()
        if (connection != null) runCatching { context.unbindService(connection) }.withLog()
        // A stale/unbound connection must not prevent stopSelf and the service's lease cleanup.
        if (stopService) runCatching { service?.stopSelf() }.withLog()
    }

    private suspend fun getService(): AbstractProcessingService = withMainContext {
        if (mService == null) {
            bindService()
        } else if (mBinder!!.isBinderAlive.not()) {
            destroyService()
            bindService()
        } else {
            mService!!
        }
    }

    suspend fun initialize(selectionScope: BackupSelectionScope = BackupSelectionScope.GlobalActivated) =
        getService().initialize(selectionScope)

    suspend fun preprocessing() = getService().preprocessing()

    suspend fun processing() = getService().processing()

    suspend fun postProcessing() = getService().postProcessing()
}
