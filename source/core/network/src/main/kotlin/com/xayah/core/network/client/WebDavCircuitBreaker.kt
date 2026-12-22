package com.xayah.core.network.client

import com.xayah.core.util.UploadPacer
import java.io.IOException
import java.io.InterruptedIOException

/**
 * 会话级熔断器在多轮冷却+探针恢复仍失败后抛出的体面暂停异常（B2）。
 * 归类为不可重试，交由上层保留 R2 checkpoint 供稍后断点续传，不再死磕激怒风控。
 */
class WebDavCircuitOpenException(
    message: String,
    cause: Throwable? = null,
) : IOException(message, cause)

/**
 * 后端无关的会话级熔断器与轻量探针恢复（B2）。
 *
 * 状态流转：
 * - `CLOSED`：正常上传；连续命中限流（418/429/503）或长超时/停滞达到 [tripThreshold]（默认 3 次）后切入 `OPEN`。
 * - `OPEN`：禁止发送大文件 PUT，进入冷却期（默认 5 分钟 → 10 分钟）；冷却结束后切入 `HALF_OPEN`。
 * - `HALF_OPEN`：仅发 1 个轻量探针（PROPFIND Depth: 0）；探针成功则回切 `CLOSED` 恢复上传；
 *   探针仍失败则进入下一轮冷却；超过 [maxCooldownCycles] 轮后抛出 [WebDavCircuitOpenException] 体面暂停并保留断点。
 */
class WebDavCircuitBreaker(
    val tripThreshold: Int = DEFAULT_TRIP_THRESHOLD,
    val cooldownScheduleMs: LongArray = DEFAULT_COOLDOWN_SCHEDULE_MS,
    val maxCooldownCycles: Int = DEFAULT_MAX_COOLDOWN_CYCLES,
    private val clockMs: () -> Long = { System.nanoTime() / 1_000_000L },
    private val sleeper: (Long) -> Unit = UploadPacer::interruptibleSleep,
) {
    enum class State {
        CLOSED,
        OPEN,
        HALF_OPEN,
    }

    data class Snapshot(
        val state: State,
        val consecutiveSignals: Int,
        val cooldownCyclesCompleted: Int,
        val openUntilMs: Long,
    )

    private val lock = Object()
    private var state: State = State.CLOSED
    private var consecutiveSignals: Int = 0
    private var cooldownCyclesCompleted: Int = 0
    private var openUntilMs: Long = 0L
    private var openGeneration: Long = 0L
    private var probeInFlight: Boolean = false

    fun snapshot(): Snapshot = synchronized(lock) {
        Snapshot(state, consecutiveSignals, cooldownCyclesCompleted, openUntilMs)
    }

    fun isOpen(): Boolean = synchronized(lock) { state == State.OPEN }

    /** 上传或探针成功后重置熔断状态。 */
    fun onSuccess() = synchronized(lock) {
        state = State.CLOSED
        consecutiveSignals = 0
        cooldownCyclesCompleted = 0
        openUntilMs = 0L
        probeInFlight = false
        lock.notifyAll()
    }

    /** 记录一次限流信号（418/429/503）；返回 true 表示本次信号触发了熔断开启。 */
    fun onRateLimitHit(statusCode: Int = 418): Boolean = recordTripSignal()

    /** 记录一次长超时或低速看门狗停滞信号；返回 true 表示本次信号触发了熔断开启。 */
    fun onLongTimeoutOrStallHit(): Boolean = recordTripSignal()

    private fun recordTripSignal(): Boolean = synchronized(lock) {
        consecutiveSignals++
        if (state == State.CLOSED && consecutiveSignals >= tripThreshold) {
            openLocked()
            return@synchronized true
        }
        false
    }

    private fun openLocked() {
        state = State.OPEN
        openGeneration++
        val idx = cooldownCyclesCompleted.coerceAtMost((cooldownScheduleMs.size - 1).coerceAtLeast(0))
        val cooldownMs = cooldownScheduleMs.getOrElse(idx) { DEFAULT_COOLDOWN_SCHEDULE_MS.last() }
        openUntilMs = clockMs() + cooldownMs
    }

    /**
     * 在发起大文件 PUT 之前调用。
     * 若当前处于 `OPEN`，等待冷却期满后进入 `HALF_OPEN` 并执行 1 次轻量 [probe]；
     * 探针成功恢复 `CLOSED`；若连续 [maxCooldownCycles] 轮冷却+探针均失败，抛出 [WebDavCircuitOpenException]。
     */
    fun beforeDataUpload(
        probe: () -> Unit,
        onStatus: (String) -> Unit = {},
    ) {
        while (true) {
            val waitState: Triple<Long, Int, Long>? = synchronized(lock) {
                while (probeInFlight) {
                    try {
                        lock.wait()
                    } catch (e: InterruptedException) {
                        Thread.currentThread().interrupt()
                        throw InterruptedIOException("Circuit breaker wait interrupted").apply { initCause(e) }
                    }
                }
                if (state != State.OPEN) return
                if (cooldownCyclesCompleted >= maxCooldownCycles) {
                    throw WebDavCircuitOpenException(
                        "Upload paused by circuit breaker after $cooldownCyclesCompleted cooldown cycle(s); checkpoint preserved for resume"
                    )
                }
                val remaining = (openUntilMs - clockMs()).coerceAtLeast(0L)
                Triple(remaining, cooldownCyclesCompleted + 1, openGeneration)
            }
            if (waitState == null) return
            val (waitMs, cycleNumber, observedGeneration) = waitState
            if (waitMs > 0L) {
                onStatus(
                    "Circuit breaker OPEN: cooling down ${waitMs / 1000L}s before probe " +
                        "(cycle $cycleNumber/$maxCooldownCycles)"
                )
                sleeper(waitMs)
            }
            val claimedProbe = synchronized(lock) {
                while (probeInFlight) {
                    try {
                        lock.wait()
                    } catch (e: InterruptedException) {
                        Thread.currentThread().interrupt()
                        throw InterruptedIOException("Circuit breaker wait interrupted").apply { initCause(e) }
                    }
                }
                if (state != State.OPEN) return
                if (cooldownCyclesCompleted >= maxCooldownCycles) {
                    throw WebDavCircuitOpenException(
                        "Upload paused by circuit breaker after $cooldownCyclesCompleted cooldown cycle(s); checkpoint preserved for resume"
                    )
                }
                if (openGeneration != observedGeneration || cooldownCyclesCompleted + 1 != cycleNumber) {
                    false
                } else {
                    state = State.HALF_OPEN
                    probeInFlight = true
                    true
                }
            }
            if (!claimedProbe) continue
            try {
                onStatus("Circuit breaker HALF_OPEN: sending lightweight PROPFIND probe (cycle $cycleNumber/$maxCooldownCycles)")
                probe()
                val outcome = synchronized(lock) {
                    when {
                        state == State.HALF_OPEN && openGeneration == observedGeneration -> {
                            state = State.CLOSED
                            consecutiveSignals = 0
                            cooldownCyclesCompleted = 0
                            openUntilMs = 0L
                            probeInFlight = false
                            lock.notifyAll()
                            1
                        }
                        state == State.CLOSED -> {
                            lock.notifyAll()
                            0
                        }
                        else -> {
                            lock.notifyAll()
                            -1
                        }
                    }
                }
                if (outcome == 1) {
                    onStatus("Circuit breaker CLOSED: lightweight probe succeeded, resuming upload")
                    return
                }
                if (outcome == 0) return
                continue
            } catch (probeFailure: IOException) {
                if (probeFailure is java.nio.channels.ClosedByInterruptException) {
                    Thread.currentThread().interrupt()
                }
                if (Thread.currentThread().isInterrupted) {
                    synchronized(lock) {
                        if (state == State.HALF_OPEN && openGeneration == observedGeneration) {
                            state = State.OPEN
                            probeInFlight = false
                        }
                        lock.notifyAll()
                    }
                    throw probeFailure
                }
                var shouldContinue = false
                synchronized(lock) {
                    if (state == State.HALF_OPEN && openGeneration == observedGeneration) {
                        probeInFlight = false
                        cooldownCyclesCompleted++
                        if (cooldownCyclesCompleted >= maxCooldownCycles) {
                            state = State.OPEN
                            lock.notifyAll()
                            throw WebDavCircuitOpenException(
                                "Upload paused by circuit breaker: probe failed after $cooldownCyclesCompleted/$maxCooldownCycles cooldown cycle(s) (${probeFailure.message}); checkpoint preserved",
                                probeFailure,
                            )
                        }
                        openLocked()
                        lock.notifyAll()
                        shouldContinue = true
                    } else {
                        if (state != State.CLOSED) shouldContinue = true
                        lock.notifyAll()
                    }
                }
                if (!shouldContinue) return
            } catch (nonIo: Throwable) {
                // 避免取消/运行时异常导致熔断器永久卡死在 HALF_OPEN 状态
                synchronized(lock) {
                    if (state == State.HALF_OPEN && openGeneration == observedGeneration) {
                        state = State.OPEN
                        probeInFlight = false
                    }
                    lock.notifyAll()
                }
                throw nonIo
            }
        }
    }

    companion object {
        const val DEFAULT_TRIP_THRESHOLD: Int = 3
        val DEFAULT_COOLDOWN_SCHEDULE_MS: LongArray = longArrayOf(300_000L, 600_000L) // 5 min -> 10 min
        const val DEFAULT_MAX_COOLDOWN_CYCLES: Int = 2
    }
}
