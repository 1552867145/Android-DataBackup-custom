package com.xayah.core.network.client

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.EOFException
import java.io.IOException
import java.io.InterruptedIOException
import java.net.ConnectException
import java.net.SocketException
import java.net.SocketTimeoutException
import java.net.UnknownHostException
import javax.net.ssl.SSLException
import javax.net.ssl.SSLHandshakeException
import javax.net.ssl.SSLPeerUnverifiedException

class WebDavRetryPolicyTest {

    @Test
    fun classifiesRateLimitedTransientAndNonRetryableHttpCodes() {
        val policy = WebDavRetryPolicy(jitterUnitRandom = { 0.0 }, sleeper = {})

        for (code in listOf(418, 429, 503)) {
            assertEquals("code=$code", WebDavRetryPolicy.RetryCategory.RATE_LIMITED, policy.classifyStatusCode(code))
            val decision = policy.evaluateRetry(WebDavHttpException("PUT", "p", code, "err"), attempt = 0)
            assertTrue("code=$code should retry", decision.shouldRetry)
            assertEquals(30_000L, decision.delayMs)
        }

        for (code in listOf(408, 500, 502, 504, 522)) {
            assertEquals("code=$code", WebDavRetryPolicy.RetryCategory.TRANSIENT_SERVER_OR_IO, policy.classifyStatusCode(code))
        }

        for (code in listOf(400, 401, 403, 404, 405, 409, 412, 413, 415, 422, 501, 507)) {
            assertEquals("code=$code", WebDavRetryPolicy.RetryCategory.NON_RETRYABLE, policy.classifyStatusCode(code))
            val decision = policy.evaluateRetry(WebDavHttpException("PUT", "p", code, "err"), attempt = 0)
            assertFalse("code=$code must have zero retries", decision.shouldRetry)
            assertEquals(0L, decision.delayMs)
            assertEquals(0, decision.maxRetries)
        }
    }

    @Test
    fun classifiesNetworkExceptionsVsNonRetryableErrors() {
        val policy = WebDavRetryPolicy(jitterUnitRandom = { 0.0 }, sleeper = {})

        val retryable = listOf(
            SocketException("Connection timed out"),
            SocketTimeoutException("timeout"),
            EOFException("unexpected end of stream"),
            ConnectException("Connection refused"),
            UnknownHostException("dns"),
            SSLException("Connection reset by peer"),
            InterruptedIOException("timeout"),
            IOException("unexpected end of stream on http://host"),
        )
        retryable.forEach { err ->
            assertEquals(
                "Expected transient for ${err.javaClass.simpleName}: ${err.message}",
                WebDavRetryPolicy.RetryCategory.TRANSIENT_SERVER_OR_IO,
                policy.classify(err),
            )
        }

        val nonRetryable = listOf(
            SSLHandshakeException("cert invalid"),
            SSLPeerUnverifiedException("hostname mismatch"),
            InterruptedException("cancelled"),
            IOException("Remote file already exists: foo"),
            IOException("Unsafe XML declaration"),
            IllegalArgumentException("bad arg"),
        )
        nonRetryable.forEach { err ->
            assertEquals(
                "Expected non-retryable for ${err.javaClass.simpleName}: ${err.message}",
                WebDavRetryPolicy.RetryCategory.NON_RETRYABLE,
                policy.classify(err),
            )
        }
    }

    @Test
    fun parsesNumericAndHttpDateRetryAfterHeadersAndHonorsDelayFloor() {
        val nowMs = 1_760_000_000_000L
        assertEquals(45L, WebDavHttpException.parseRetryAfterSeconds("45", nowMs))
        assertEquals(0L, WebDavHttpException.parseRetryAfterSeconds("0", nowMs))
        assertNull(WebDavHttpException.parseRetryAfterSeconds("not-a-date", nowMs))
        assertNull(WebDavHttpException.parseRetryAfterSeconds(null, nowMs))

        // RFC 1123 date 120 seconds after Fri, 09 Oct 2025 08:53:20 GMT (= 1760000000000L)
        val futureDate = "Thu, 09 Oct 2025 08:55:20 GMT"
        val parsed = WebDavHttpException.parseRetryAfterSeconds(futureDate, nowMs)
        assertEquals(120L, parsed)

        val policy = WebDavRetryPolicy(jitterUnitRandom = { 0.0 }, sleeper = {})
        // Retry-After 90s > base 30s -> waits 90s
        val decision = policy.evaluateRetry(
            WebDavHttpException("PUT", "p", 429, "Too Many Requests", retryAfterSeconds = 90L),
            attempt = 0,
        )
        assertTrue(decision.shouldRetry)
        assertEquals(90_000L, decision.delayMs)

        // Retry-After 9999s -> capped at maxRetryAfterMs (600s)
        val capped = policy.evaluateRetry(
            WebDavHttpException("PUT", "p", 429, "Too Many Requests", retryAfterSeconds = 9999L),
            attempt = 0,
        )
        assertEquals(WebDavRetryPolicy.DEFAULT_MAX_RETRY_AFTER_MS, capped.delayMs)
    }

    @Test
    fun consecutiveTransientFailuresEscalateToLongBackoffAndResetOnSuccess() {
        val policy = WebDavRetryPolicy(
            consecutiveEscalationThreshold = 2,
            jitterUnitRandom = { 0.0 },
            sleeper = {},
        )

        val first = policy.evaluateRetry(WebDavHttpException("PUT", "p", 500, "ISE"), attempt = 0)
        assertTrue(first.shouldRetry)
        assertFalse(first.escalated)
        assertEquals(5_000L, first.delayMs)

        val second = policy.evaluateRetry(SocketTimeoutException("write timeout"), attempt = 1)
        assertTrue(second.shouldRetry)
        assertTrue(second.escalated)
        // Escalated to long backoff tier: index 1 of [30s, 60s, 120s, 240s, 300s] = 60s
        assertEquals(60_000L, second.delayMs)

        policy.recordSuccess()
        assertEquals(0, policy.consecutiveTransientCount())

        val afterReset = policy.evaluateRetry(WebDavHttpException("PUT", "p", 500, "ISE"), attempt = 0)
        assertFalse(afterReset.escalated)
        assertEquals(5_000L, afterReset.delayMs)
    }

    @Test
    fun uploadTimeoutsDecoupleWriteFromDynamicReadAndCallTimeouts() {
        val tiny = WebDavUploadTimeouts.forFileSize(1024L)
        assertEquals(120L, tiny.writeTimeoutSec)
        assertEquals(180L, tiny.readTimeoutSec)
        assertEquals(300L, tiny.callTimeoutSec)

        val halfGib = WebDavUploadTimeouts.forFileSize(512L * 1024L * 1024L)
        assertEquals(120L, halfGib.writeTimeoutSec)
        assertEquals(376L, halfGib.readTimeoutSec) // 512/2 + 120 = 376
        assertEquals(1400L, halfGib.callTimeoutSec) // 1024 + 376 = 1400

        val oneGib = WebDavUploadTimeouts.forFileSize(1024L * 1024L * 1024L)
        assertEquals(120L, oneGib.writeTimeoutSec)
        assertEquals(600L, oneGib.readTimeoutSec) // clamped to 600s
        assertEquals(2648L, oneGib.callTimeoutSec) // 2048 + 600 = 2648
    }
}
