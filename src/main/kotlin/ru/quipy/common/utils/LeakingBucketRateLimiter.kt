package ru.quipy.common.utils

import java.time.Duration
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit

class LeakingBucketRateLimiter(
    rate: Long,
    window: Duration,
    bucketSize: Int,
) : RateLimiter, AutoCloseable {
    private val queue = LinkedBlockingQueue<Int>(bucketSize)
    private val drain = rateLimiterScheduler.scheduleWithFixedDelay({
        for (i in 0..rate) {
            queue.poll() ?: break
        }
    }, window.toNanos(), window.toNanos(), TimeUnit.NANOSECONDS)

    override fun tick(): Boolean = queue.offer(1)

    override fun close() {
        drain.cancel(false)
    }
}
