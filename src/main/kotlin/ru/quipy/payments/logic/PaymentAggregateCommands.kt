package ru.quipy.payments.logic

import ru.quipy.payments.api.PaymentCreatedEvent
import ru.quipy.payments.api.PaymentProcessedEvent
import java.time.Duration
import java.util.*


fun PaymentAggregateState.create(id: UUID, orderId: UUID, amount: Int): PaymentCreatedEvent {
    return PaymentCreatedEvent(
        paymentId = id,
        orderId = orderId,
        amount = amount,
    )
}

fun PaymentAggregateState.logProcessing(
    success: Boolean,
    processedAt: Long,
    transactionId: UUID? = null,
    reason: String? = null,
    sentAt: Long? = null,
    timeBeforeSend: Duration? = null,
): PaymentProcessedEvent {
    val submission = transactionId?.let(submissions::get)
    val submittedAt = submission?.timeStarted ?: sentAt ?: 0
    val spentInQueueDuration = submission?.spentInQueue ?: timeBeforeSend ?: Duration.ZERO

    return PaymentProcessedEvent(
        this.getId(), success, this.orderId, submittedAt, processedAt,
        this.amount!!, transactionId, reason, spentInQueueDuration,
    )
}