package ru.quipy.payments.logic

import java.time.Duration
import java.util.UUID
import java.util.concurrent.CompletableFuture

interface PaymentService {
    fun selectAccount(): PaymentExternalSystemAdapter?
}

interface PaymentExternalSystemAdapter : AutoCloseable {
    /** Returns the delay before starting the payment, or null if it cannot be admitted. */
    fun reserveAdmissionDelayNanos(deadline: Long, pending: Int): Long?

    fun performPayment(paymentId: UUID, amount: Int, deadline: Long): CompletableFuture<PaymentResult>

    fun price(): Int

    fun isEnabled(): Boolean
}

enum class PaymentOutcome {
    SUCCESS,
    DEADLINE,
    TEMPORARY_ERROR,
    PROVIDER_TIMEOUT,
    PROVIDER_RATE_LIMIT,
    PROVIDER_REJECTED,
    CONNECTION_FAILED,
    CLIENT_TIMEOUT,
    RESPONSE_ERROR,
    PROCESSING_CANCELLED,
    PROCESSING_ERROR;

    val reason = name.lowercase()
}

data class PaymentResult(
    val transactionId: UUID,
    val outcome: PaymentOutcome,
    val sentAt: Long? = null,
    val processedAt: Long = System.currentTimeMillis(),
) {
    val success: Boolean get() = outcome == PaymentOutcome.SUCCESS
}

/**
 * Describes properties of payment-provider accounts.
 */
data class PaymentAccountProperties(
    val serviceName: String,
    val accountName: String,
    val parallelRequests: Int,
    val rateLimitPerSec: Int,
    val price: Int,
    val averageProcessingTime: Duration = Duration.ofSeconds(11),
    val enabled: Boolean = true,
)

/**
 * Describes response from external service.
 */
class ExternalSysResponse(
    val transactionId: String,
    val paymentId: String,
    val result: Boolean,
    val message: String? = null,
)
