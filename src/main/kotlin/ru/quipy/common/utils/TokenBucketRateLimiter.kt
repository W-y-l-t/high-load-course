package ru.quipy.common.utils

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class TokenBucketRateLimiter(
    rate: Int,
    bucketMaxCapacity: Int,
    window: Long,
    timeUnit: TimeUnit = TimeUnit.MINUTES,
) : RateLimiter, AutoCloseable {
    private val bucket = AtomicInteger(minOf(rate, bucketMaxCapacity))
    private val refill = rateLimiterScheduler.scheduleAtFixedRate({
        bucket.updateAndGet { current -> minOf(current + rate.toLong(), bucketMaxCapacity.toLong()).toInt() }
    }, window, window, timeUnit)

    override fun tick(): Boolean = bucket.getAndUpdate { tokens ->
        if (tokens > 0) tokens - 1 else tokens
    } > 0

    override fun close() {
        refill.cancel(false)
    }
}
