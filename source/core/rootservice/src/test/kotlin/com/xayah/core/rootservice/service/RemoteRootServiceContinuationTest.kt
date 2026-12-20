package com.xayah.core.rootservice.service

import kotlinx.coroutines.CancellableContinuation
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.suspendCancellableCoroutine
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.IOException

class RemoteRootServiceContinuationTest {
    @Test
    fun `disconnect callback after connect does not throw Already resumed while parent job is active`() = runBlocking {
        lateinit var captured: CancellableContinuation<String>
        val result = suspendCancellableCoroutine<String> { continuation ->
            captured = continuation
            assertTrue(resumeIfActive(continuation, "connected"))
        }
        assertEquals("connected", result)
        // Parent coroutine is still active, but continuation itself is already resumed.
        assertTrue(captured.context.isActive)
        assertFalse(captured.isActive)
        assertFalse(resumeWithExceptionIfActive(captured, IOException("Service disconnected")))
        assertFalse(resumeIfActive(captured, "duplicate"))
    }

    @Test
    fun `cancelled continuation is not resumed by late callbacks`() = runBlocking {
        lateinit var captured: CancellableContinuation<String>
        val job = launch {
            suspendCancellableCoroutine<String> { continuation ->
                captured = continuation
            }
        }
        delay(20)
        job.cancel()
        job.join()
        assertFalse(captured.isActive)
        assertFalse(resumeIfActive(captured, "late-connect"))
        assertFalse(resumeWithExceptionIfActive(captured, IOException("late-disconnect")))
    }
}
