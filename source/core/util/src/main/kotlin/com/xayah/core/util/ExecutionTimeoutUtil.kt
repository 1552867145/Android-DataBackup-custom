package com.xayah.core.util

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withTimeout
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.ThreadFactory
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException

/**
 * Runs blocking shell / Binder calls with a hard timeout and immediate coroutine cancellation.
 *
 * When a timeout or cancellation occurs, [onCancel] is invoked (for example to close a dedicated
 * shell or pipe FD and unblock the worker) and the calling coroutine resumes immediately instead
 * of waiting indefinitely for the blocked thread.
 */
object ExecutionTimeoutUtil {
    const val DEFAULT_SHELL_TIMEOUT_MS: Long = 5L * 60L * 1000L
    const val LONG_SHELL_TIMEOUT_MS: Long = 4L * 60L * 60L * 1000L
    const val DEFAULT_BINDER_TIMEOUT_MS: Long = 2L * 60L * 1000L
    const val LONG_BINDER_TIMEOUT_MS: Long = 2L * 60L * 60L * 1000L

    private val threadCounter = AtomicInteger(1)
    private val blockingExecutor: ExecutorService = Executors.newCachedThreadPool(
        ThreadFactory { runnable ->
            Thread(runnable, "db-cancellable-io-${threadCounter.getAndIncrement()}").apply {
                isDaemon = true
            }
        }
    )

    suspend fun <T> runBlockingCancellable(
        timeoutMs: Long,
        operation: String = "blocking-op",
        onCancel: (() -> Unit)? = null,
        executor: ExecutorService = blockingExecutor,
        block: () -> T,
    ): T {
        val runBlock: suspend () -> T = {
            suspendCancellableCoroutine { cont ->
                val cancelled = AtomicBoolean(false)
                val future = executor.submit {
                    try {
                        val value = block()
                        if (cont.isActive) {
                            cont.resume(value)
                        }
                    } catch (t: Throwable) {
                        if (cont.isActive) {
                            cont.resumeWithException(t)
                        }
                    }
                }
                cont.invokeOnCancellation {
                    if (cancelled.compareAndSet(false, true)) {
                        runCatching { onCancel?.invoke() }
                        future.cancel(true)
                    }
                }
            }
        }
        return if (timeoutMs > 0L) {
            try {
                withTimeout(timeoutMs) { runBlock() }
            } catch (e: TimeoutCancellationException) {
                throw CancellationException("$operation timed out after ${timeoutMs}ms", e)
            }
        } else {
            runBlock()
        }
    }
}
