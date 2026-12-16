package ru.quipy.payments.logic

import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Tags
import io.micrometer.core.instrument.binder.jvm.ExecutorServiceMetrics
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import java.util.concurrent.ThreadPoolExecutor

@Component
class PaymentExecutorMetrics(
    private val meterRegistry: MeterRegistry,
    @param:Value("\${payment.service-name}") private val serviceName: String,
) {
    private val tags = Tags.of("service", serviceName)
    private val deferred = meterRegistry.counter("payments.admission.deferred", tags)

    fun bindTo(executor: ThreadPoolExecutor, inFlight: () -> Int) {
        Gauge.builder("payments.accepted.inflight", inFlight) { it().toDouble() }
            .description("Payments from admission until the final result is stored")
            .tags(tags).strongReference(true).register(meterRegistry)
        ExecutorServiceMetrics(
            executor,
            "payment-submission-executor",
            tags,
        ).bindTo(meterRegistry)
    }

    fun deferred() = deferred.increment()
}
