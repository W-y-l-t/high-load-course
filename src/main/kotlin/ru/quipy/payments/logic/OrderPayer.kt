package ru.quipy.payments.logic

import jakarta.annotation.PreDestroy
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.time.Duration
import java.util.UUID
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Executors
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.Semaphore
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit

@Service
class OrderPayer(
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentService: PaymentService,
    private val metrics: PaymentExecutorMetrics,
    @Value("\${payment.executor.threads}") threads: Int,
    @param:Value("\${payment.max-pending}") private val maxPending: Int,
) {
    private val logger = LoggerFactory.getLogger(OrderPayer::class.java)
    @Volatile
    private var stopping = false

    // Each accepted payment owns one slot through its final write, including all HTTP attempts.
    private val slots = Semaphore(maxPending)
    private val admissionTimer = Executors.newSingleThreadScheduledExecutor(NamedThreadFactory("payment-admission"))
    private val paymentExecutor = ThreadPoolExecutor(
        threads,
        threads,
        0L,
        TimeUnit.MILLISECONDS,
        ArrayBlockingQueue(maxPending),
        NamedThreadFactory("payment-submission-executor"),
        ThreadPoolExecutor.AbortPolicy()
    )

    init {
        metrics.bindTo(paymentExecutor) { maxPending - slots.availablePermits() }
    }

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): CompletableFuture<Long> {
        val createdAt = now()
        val account = paymentService.selectAccount() ?: throw RejectedExecutionException("no_account")
        val delayNanos = reserve(account, deadline)

        val accepted = try {
            waitForAdmission(delayNanos).thenApplyAsync({
                paymentESService.create { it.create(paymentId, orderId, amount) }
                createdAt
            }, paymentExecutor)
        } catch (e: RejectedExecutionException) {
            slots.release()
            throw e
        }

        accepted.thenCompose { account.performPayment(paymentId, amount, deadline) }
            .thenAcceptAsync({ result -> saveResult(paymentId, createdAt, result) }, paymentExecutor)
            .whenComplete { _, error ->
                slots.release()
                if (error != null) logger.error("Payment {} failed", paymentId, error)
            }

        return accepted
    }

    @Synchronized
    private fun reserve(account: PaymentExternalSystemAdapter, deadline: Long): Long {
        val pending = maxPending - slots.availablePermits()
        if (stopping || pending >= maxPending) throw RejectedExecutionException("capacity")
        val delay = account.reserveAdmissionDelayNanos(deadline, pending) ?: throw RejectedExecutionException("admission")
        if (!slots.tryAcquire()) throw RejectedExecutionException("capacity")
        return delay
    }

    private fun waitForAdmission(delayNanos: Long): CompletableFuture<Unit> {
        if (delayNanos == 0L) return CompletableFuture.completedFuture(Unit)

        // The payment owns a slot while waiting. The timer only signals readiness for JDBC.
        val ready = CompletableFuture<Unit>()
        admissionTimer.schedule({ ready.complete(Unit) }, delayNanos, TimeUnit.NANOSECONDS)
        metrics.deferred()
        return ready
    }

    private fun saveResult(paymentId: UUID, createdAt: Long, result: PaymentResult) {
        paymentESService.update(paymentId) {
            it.logProcessing(
                result.success, result.processedAt, result.transactionId, result.outcome.reason,
                sentAt = result.sentAt,
                timeBeforeSend = result.sentAt?.let { time ->
                    Duration.ofMillis((time - createdAt).coerceAtLeast(0))
                },
            )
        }
    }

    @PreDestroy
    fun stop() {
        // Keep the database executor available while outstanding calls finish.
        stopping = true
        try {
            if (!slots.tryAcquire(maxPending, 30, TimeUnit.SECONDS)) {
                paymentService.selectAccount()?.close()
                if (!slots.tryAcquire(maxPending, 5, TimeUnit.SECONDS)) {
                    logger.warn("Stopping with {} unfinished payments", maxPending - slots.availablePermits())
                }
            }
        } finally {
            admissionTimer.shutdown()
            paymentExecutor.shutdown()
        }
    }
}
