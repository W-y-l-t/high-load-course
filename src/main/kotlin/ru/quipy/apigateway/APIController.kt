package ru.quipy.apigateway

import io.micrometer.core.instrument.MeterRegistry
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*
import ru.quipy.common.utils.RequestMetrics
import ru.quipy.orders.repository.OrderRepository
import ru.quipy.payments.logic.OrderPayer
import java.util.*
import java.util.concurrent.CompletableFuture
import java.util.concurrent.RejectedExecutionException

@RestController
class APIController(
        private val meterRegistry: MeterRegistry,
        private val requestMetrics: RequestMetrics) {

    val logger: Logger = LoggerFactory.getLogger(APIController::class.java)

    private val rejectedPayments = meterRegistry.counter("payments.admission.rejected")
    @Autowired
    private lateinit var orderRepository: OrderRepository

    @Autowired
    private lateinit var orderPayer: OrderPayer

    @PostMapping("/users")
    fun createUser(@RequestBody req: CreateUserRequest): User {
        return User(UUID.randomUUID(), req.name)
    }

    data class CreateUserRequest(val name: String, val password: String)

    data class User(val id: UUID, val name: String)

    @PostMapping("/orders")
    fun createOrder(@RequestParam userId: UUID, @RequestParam price: Int): Order {
        val order = Order(
            UUID.randomUUID(),
            userId,
            System.currentTimeMillis(),
            OrderStatus.COLLECTING,
            price,
        )
        return orderRepository.save(order)
    }

    data class Order(
        val id: UUID,
        val userId: UUID,
        val timeCreated: Long,
        val status: OrderStatus,
        val price: Int,
    )

    enum class OrderStatus {
        COLLECTING,
        PAYMENT_IN_PROGRESS,
        PAID,
    }

    @PostMapping("/orders/{orderId}/payment")
    fun payOrder(
        @PathVariable orderId: UUID,
        @RequestParam deadline: Long,
    ): CompletableFuture<ResponseEntity<PaymentSubmissionDto>> {
        requestMetrics.incoming.increment()

        val accepted = try {
            orderRepository.submitPayment(orderId) { order, paymentId ->
                orderPayer.processPayment(orderId, order.price, paymentId, deadline)
            }
        } catch (e: RejectedExecutionException) {
            rejectedPayments.increment()
            logger.debug("Payment admission rejected: {}", e.message)
            // Bombardier expects the next attempt's Unix timestamp in milliseconds.
            val retryAt = System.currentTimeMillis() + 100L
            val response = ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                .header(HttpHeaders.RETRY_AFTER, retryAt.toString())
                .build<PaymentSubmissionDto>()
            return CompletableFuture.completedFuture(response)
        }

        return accepted.thenApply { ResponseEntity.ok(it) }.exceptionally {
            ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).build()
        }
    }

    class PaymentSubmissionDto(
        val timestamp: Long,
        val transactionId: UUID
    )
}
