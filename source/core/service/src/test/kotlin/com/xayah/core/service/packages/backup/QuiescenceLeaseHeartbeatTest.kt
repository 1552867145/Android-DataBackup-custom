package com.xayah.core.service.packages.backup

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

class QuiescenceLeaseHeartbeatTest {
    @Test
    fun heartbeatRenewsLeasePeriodicallyAndStopsCleanly() = runBlocking {
        val renewals = AtomicInteger(0)
        val handle = QuiescenceLeaseHeartbeat.start(
            parentContext = coroutineContext,
            intervalMs = 25L,
            dispatcher = coroutineContext,
        ) {
            renewals.incrementAndGet()
        }
        assertTrue(handle.isActive)
        delay(110L)
        handle.stop()
        assertFalse(handle.isActive)
        val countAtStop = renewals.get()
        assertTrue("Expected at least 3 periodic lease renewals, got $countAtStop", countAtStop >= 3)
        delay(80L)
        assertEquals("No renewals should occur after stop()", countAtStop, renewals.get())
    }

    @Test
    fun heartbeatStopsGracefullyOnRenewalFailureWithoutCrashingParent() = runBlocking {
        val renewals = AtomicInteger(0)
        val recordedError = AtomicReference<Throwable?>(null)
        val handle = QuiescenceLeaseHeartbeat.start(
            parentContext = coroutineContext,
            intervalMs = 20L,
            dispatcher = coroutineContext,
            onError = { recordedError.set(it) },
        ) {
            if (renewals.incrementAndGet() == 2) {
                throw IllegalStateException("Backup guard was lost")
            }
        }
        delay(120L)
        assertTrue("Parent coroutine must remain active after heartbeat failure", isActive)
        assertFalse("Heartbeat must exit loop after renewal failure", handle.isActive)
        assertEquals(2, renewals.get())
        assertEquals("Backup guard was lost", recordedError.get()?.message)
        handle.stop()
    }

    @Test
    fun heartbeatCancelsAutomaticallyWhenParentScopeCancels() = runBlocking {
        val renewals = AtomicInteger(0)
        val cancelledSeen = AtomicInteger(0)
        val parentJob = SupervisorJob()
        val parentScope = CoroutineScope(coroutineContext + parentJob)
        val handle = QuiescenceLeaseHeartbeat.start(
            parentContext = parentScope.coroutineContext,
            intervalMs = 20L,
            dispatcher = coroutineContext,
        ) {
            try {
                renewals.incrementAndGet()
                delay(500L)
            } catch (e: CancellationException) {
                cancelledSeen.incrementAndGet()
                throw e
            }
        }
        delay(45L)
        parentScope.cancel()
        delay(40L)
        assertFalse("Heartbeat must stop when parent scope cancels", handle.isActive)
        assertTrue("Expected at least one renewal start", renewals.get() >= 1)
        assertEquals(1, cancelledSeen.get())
    }
}
