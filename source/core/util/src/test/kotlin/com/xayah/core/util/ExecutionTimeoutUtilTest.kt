package com.xayah.core.util

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

class ExecutionTimeoutUtilTest {
    @Test
    fun `returns value when block completes before timeout`() = runBlocking {
        val result = ExecutionTimeoutUtil.runBlockingCancellable(
            timeoutMs = 2_000L,
            operation = "fast-op",
        ) {
            "ok"
        }
        assertEquals("ok", result)
    }

    @Test
    fun `times out and invokes onCancel when block hangs`() = runBlocking {
        val cancelCalled = AtomicBoolean(false)
        val release = CountDownLatch(1)
        val start = System.nanoTime()
        try {
            ExecutionTimeoutUtil.runBlockingCancellable(
                timeoutMs = 150L,
                operation = "hung-op",
                onCancel = {
                    cancelCalled.set(true)
                    release.countDown()
                },
            ) {
                release.await(5, TimeUnit.SECONDS)
                "never"
            }
            fail("Expected timeout CancellationException")
        } catch (e: CancellationException) {
            assertTrue(e.message?.contains("timed out") == true)
        }
        val elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)
        assertTrue("onCancel should be invoked on timeout", cancelCalled.get())
        assertTrue("Should return promptly on timeout, elapsed=${elapsedMs}ms", elapsedMs < 1_500L)
    }

    @Test
    fun `cancelling coroutine unblocks immediately and invokes onCancel`() = runBlocking {
        val cancelCalled = AtomicBoolean(false)
        val release = CountDownLatch(1)
        val job = async {
            ExecutionTimeoutUtil.runBlockingCancellable(
                timeoutMs = 10_000L,
                operation = "cancel-op",
                onCancel = {
                    cancelCalled.set(true)
                    release.countDown()
                },
            ) {
                release.await(5, TimeUnit.SECONDS)
                "never"
            }
        }
        delay(80L)
        val cancelStart = System.nanoTime()
        job.cancel()
        try {
            job.await()
            fail("Expected CancellationException")
        } catch (_: CancellationException) {
            // expected
        }
        val elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - cancelStart)
        assertTrue("onCancel should be invoked on cancel", cancelCalled.get())
        assertTrue("Should cancel promptly, elapsed=${elapsedMs}ms", elapsedMs < 1_000L)
    }
}
