package ru.quipy.orders.repository

import com.github.benmanes.caffeine.cache.Caffeine
import org.springframework.stereotype.Service
import ru.quipy.apigateway.APIController.Order
import ru.quipy.apigateway.APIController.OrderStatus
import ru.quipy.apigateway.APIController.PaymentSubmissionDto
import ru.quipy.payments.api.PaymentProcessedEvent
import ru.quipy.payments.logic.PaymentOutcome.*
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CompletableFuture

@Service
class OrderRepository {
    private class Submission(val id: UUID, val receipt: CompletableFuture<PaymentSubmissionDto>)

    private class StoredOrder(@Volatile var order: Order) {
        var submission: Submission? = null

        fun resetPayment() {
            submission = null
            order = order.copy(status = OrderStatus.COLLECTING)
        }
    }

    private val orderCache = Caffeine.newBuilder()
        .maximumSize(100_000_000)
        .expireAfterWrite(Duration.ofHours(5))
        .build<UUID, StoredOrder>()

    fun save(order: Order): Order {
        orderCache.put(order.id, StoredOrder(order))
        return order
    }

    fun findById(id: UUID): Order? = orderCache.getIfPresent(id)?.order

    fun submitPayment(
        orderId: UUID,
        submit: (Order, UUID) -> CompletableFuture<Long>,
    ): CompletableFuture<PaymentSubmissionDto> {
        val stored = orderCache.getIfPresent(orderId) ?: throw IllegalArgumentException("No such order $orderId")
        // Concurrent requests for one order share the same receipt. Only enqueueing happens under the lock.
        synchronized(stored) {
            stored.submission?.let { return it.receipt }
            val paymentId = UUID.randomUUID()
            val receipt = submit(stored.order, paymentId).thenApply { PaymentSubmissionDto(it, paymentId) }
            stored.submission = Submission(paymentId, receipt)
            stored.order = stored.order.copy(status = OrderStatus.PAYMENT_IN_PROGRESS)
            receipt.whenComplete { _, failure ->
                if (failure != null) synchronized(stored) { stored.resetPayment() }
            }
            return receipt
        }
    }

    fun paymentProcessed(event: PaymentProcessedEvent) {
        val stored = orderCache.getIfPresent(event.orderId) ?: return
        synchronized(stored) {
            if (stored.submission?.id != event.paymentId) return
            if (event.success) {
                stored.order = stored.order.copy(status = OrderStatus.PAID)
            } else {
                // A missing response leaves the charge uncertain. Keep its original receipt.
                when (event.reason) {
                    DEADLINE.reason, CONNECTION_FAILED.reason, PROVIDER_RATE_LIMIT.reason,
                    PROVIDER_REJECTED.reason, TEMPORARY_ERROR.reason -> stored.resetPayment()
                }
            }
        }
    }
}
