package ru.quipy.common.utils

import io.github.resilience4j.ratelimiter.RateLimiterConfig
import io.github.resilience4j.ratelimiter.RateLimiterRegistry
import java.time.Duration
import java.util.concurrent.Executors
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit

interface RateLimiter {
    fun tick(): Boolean
}

internal val rateLimiterScheduler = Executors.newSingleThreadScheduledExecutor(NamedThreadFactory("rate-limiter"))

class FixedWindowRateLimiter(
    private val rate: Int,
    window: Long,
    timeUnit: TimeUnit = TimeUnit.MINUTES,
) : RateLimiter, AutoCloseable {
    private val semaphore = Semaphore(rate)
    private val refill = rateLimiterScheduler.scheduleAtFixedRate({
        semaphore.release(rate - semaphore.availablePermits())
    }, window, window, timeUnit)

    override fun tick() = semaphore.tryAcquire()

    fun tickBlocking() = semaphore.acquire()

    override fun close() {
        refill.cancel(false)
    }
}

class SlowStartRateLimiter(
    private val targetRate: Int,
    timeUnit: TimeUnit = TimeUnit.MINUTES,
    slowStartOn: Boolean = true,
) : RateLimiter, AutoCloseable {
    private var currentRate = if (slowStartOn) 1 else targetRate
    private val semaphore = Semaphore(currentRate)
    private val refill = rateLimiterScheduler.scheduleAtFixedRate({
        currentRate = minOf(targetRate.toLong(), currentRate * 2L).toInt()
        semaphore.release(currentRate - semaphore.availablePermits())
    }, 1, 1, timeUnit)

    override fun tick() = semaphore.tryAcquire()

    fun tickBlocking() = semaphore.acquire()

    override fun close() {
        refill.cancel(false)
    }
}

class CountingRateLimiter(
    private val rate: Int,
    private val window: Long,
    private val timeUnit: TimeUnit = TimeUnit.SECONDS
): RateLimiter {
    var internal = RlInternal(System.currentTimeMillis(), rate)

    @Synchronized
    override fun tick(): Boolean {
        val now = System.currentTimeMillis()
        if (now - internal.segmentStart >= timeUnit.toMillis(window)) {
            internal = RlInternal(now, rate - 1)
            return true
        } else {
            if (internal.permits > 0) {
                internal.permits--
                return true
            } else {
                return false
            }
        }
    }

    class RlInternal(
        var segmentStart: Long = System.currentTimeMillis(),
        var permits: Int = 0,
    )
}

fun makeRateLimiter(accountName: String, rate: Int, timeUnit: TimeUnit = TimeUnit.SECONDS): io.github.resilience4j.ratelimiter.RateLimiter {
    val config = RateLimiterConfig.custom()
        .limitRefreshPeriod(if (timeUnit == TimeUnit.SECONDS) Duration.ofSeconds(1) else Duration.ofMinutes(1))
        .limitForPeriod(rate)
        .timeoutDuration(Duration.ofMillis(5))
        .build()

    val rateLimiterRegistry = RateLimiterRegistry.of(config)

    return rateLimiterRegistry.rateLimiter("rateLimiter:${accountName}")
}
