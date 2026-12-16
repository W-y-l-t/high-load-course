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
    private val paymentExecutor = ThreadPoolExecutor(
        threads, threads, 0L, TimeUnit.MILLISECONDS,
        ArrayBlockingQueue(maxPending),
        NamedThreadFactory("payment-submission-executor"),
        ThreadPoolExecutor.AbortPolicy(),
    )

    init {
        metrics.bindTo(paymentExecutor) { maxPending - slots.availablePermits() }
    }

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): CompletableFuture<Long> {
        val createdAt = now()
        val account = paymentService.selectAccount() ?: reject("no_account")
        reserve(account.admissionCapacity(deadline, createdAt))
        if (!account.tryAdmit()) {
            slots.release()
            reject("rate")
        }

        val accepted = try {
            CompletableFuture.supplyAsync({
                paymentESService.create { it.create(paymentId, orderId, amount) }
                metrics.accepted()
                createdAt
            }, paymentExecutor)
        } catch (e: RejectedExecutionException) {
            slots.release()
            reject("executor")
        }

        accepted.thenCompose { account.performPayment(paymentId, amount, deadline) }
            .thenAcceptAsync({ result -> saveResult(paymentId, createdAt, result) }, paymentExecutor)
            .whenComplete { _, error ->
                slots.release()
                if (error != null) {
                    val outcome = if (accepted.isCompletedExceptionally) {
                        PaymentOutcome.CREATION_WRITE_ERROR
                    } else {
                        PaymentOutcome.RESULT_WRITE_ERROR
                    }
                    metrics.finished(outcome)
                    logger.error("Payment {} failed at {}", paymentId, outcome, error)
                }
            }

        return accepted
    }

    @Synchronized
    private fun reserve(capacity: Int) {
        if (stopping) reject("executor")
        if (capacity <= 0) reject("deadline")
        if (maxPending - slots.availablePermits() >= capacity || !slots.tryAcquire()) reject("capacity")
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
        metrics.finished(result.outcome)
    }

    private fun reject(reason: String): Nothing {
        metrics.rejected(reason)
        throw RejectedExecutionException(reason)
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
            paymentExecutor.shutdown()
        }
    }
}
