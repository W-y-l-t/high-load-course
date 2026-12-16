package ru.quipy.payments.logic

import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Tags
import io.micrometer.core.instrument.Timer
import ru.quipy.common.utils.RequestMetrics
import ru.quipy.payments.logic.PaymentOutcome.*
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

internal class PaymentAccountMetrics(
    properties: PaymentAccountProperties,
    registry: MeterRegistry,
    timeoutPolicy: PaymentTimeoutPolicy,
    concurrencyLimit: Int,
) {
    private val requests = RequestMetrics(registry)
    private val inFlight = AtomicInteger()
    private val limit = properties.parallelRequests
    private val tags = Tags.of("service", properties.serviceName, "accountName", properties.accountName)
    private val exceeded = registry.counter("payments.provider.concurrency.exceeded", tags)
    private val succeeded = registry.counter("payments.provider.requests", tags.and("outcome", "success"))
    private val failed = registry.counter("payments.provider.requests", tags.and("outcome", "failure"))
    private val errors = registry.counter("payments.provider.requests", tags.and("outcome", "error"))
    private val retries = registry.counter("payments.provider.retries", tags)
    private val admissionWait = Timer.builder("payments.provider.admission.wait")
        .description("Time from attempt start to HTTP submission, including the wait for local capacity")
        .tags(tags).publishPercentiles(0.5, 0.95, 0.99).register(registry)
    private val responseTime = Timer.builder("payments.provider.response.duration")
        .description("Time from HTTP submission until the attempt finishes")
        .tags(tags).publishPercentiles(0.5, 0.95, 0.99).register(registry)
    private val durations = listOf("success", "failure", "client_timeout", "provider_timeout", "error").associateWith { outcome ->
        Timer.builder("payments.provider.request.duration")
            .description("Payment attempt duration through response decoding")
            .tags(tags.and("outcome", outcome))
            .publishPercentiles(0.5, 0.9, 0.95, 0.99)
            .register(registry)
    }

    init {
        Gauge.builder("payments.provider.inflight", inFlight) { it.get().toDouble() }
            .description("Local HTTP calls in progress, including response body consumption")
            .tags(tags).register(registry)
        Gauge.builder("payments.provider.transport.running", inFlight) { it.get().toDouble() }
            .tags(tags).register(registry)
        Gauge.builder("payments.provider.transport.limit", concurrencyLimit) { it.toDouble() }
            .tags(tags).strongReference(true).register(registry)
        Gauge.builder("payments.provider.concurrency.limit", properties) { it.parallelRequests.toDouble() }
            .description("Provider account concurrency limit")
            .tags(tags).strongReference(true).register(registry)
        Gauge.builder("payments.provider.timeout.seconds", timeoutPolicy) { it.maxServerTimeout.toMillis() / 1_000.0 }
            .description("Maximum timeout sent to the provider in seconds")
            .tags(tags.and("source", "provider")).strongReference(true).register(registry)
        Gauge.builder("payments.provider.timeout.seconds", timeoutPolicy) { it.maxCallTimeout.toMillis() / 1_000.0 }
            .description("Maximum JDK HTTP request timeout in seconds")
            .tags(tags.and("source", "client")).strongReference(true).register(registry)
    }

    fun started(isRetry: Boolean, waitNanos: Long) {
        if (inFlight.incrementAndGet() > limit) exceeded.increment()
        if (isRetry) retries.increment()
        requests.paymentOutgoing.increment()
        admissionWait.record(waitNanos, TimeUnit.NANOSECONDS)
    }

    fun finished(outcome: PaymentOutcome, elapsedNanos: Long) {
        inFlight.decrementAndGet()
        requests.served.increment()
        val durationTag = when (outcome) {
            SUCCESS, PROVIDER_TIMEOUT, CLIENT_TIMEOUT -> outcome.reason
            CONNECTION_FAILED, RESPONSE_ERROR, PROCESSING_CANCELLED -> "error"
            else -> "failure"
        }
        when (durationTag) {
            "success" -> succeeded.increment()
            "error", "client_timeout" -> errors.increment()
            else -> failed.increment()
        }
        responseTime.record(elapsedNanos, TimeUnit.NANOSECONDS)
        durations.getValue(durationTag).record(elapsedNanos, TimeUnit.NANOSECONDS)
    }
}
