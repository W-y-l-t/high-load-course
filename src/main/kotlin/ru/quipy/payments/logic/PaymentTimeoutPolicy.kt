package ru.quipy.payments.logic

import java.net.http.HttpTimeoutException
import java.time.Duration

internal class PaymentTimeoutPolicy(
    serverTimeoutMillis: Long,
    callTimeoutMillis: Long,
) {
    val maxServerTimeout: Duration = Duration.ofMillis(serverTimeoutMillis)
    val maxCallTimeout: Duration = Duration.ofMillis(callTimeoutMillis)
    private val responseBudget = maxCallTimeout.minus(maxServerTimeout)

    init {
        require(maxServerTimeout.toMillis() > 0 && responseBudget.toMillis() >= 0) {
            "Call timeout must be greater than or equal to the positive server timeout"
        }
    }

    fun callTimeout(remainingMillis: Long): Duration = minOf(maxCallTimeout, Duration.ofMillis(remainingMillis))

    fun providerTimeout(callTimeout: Duration): Duration = callTimeout.minus(responseBudget)
}

internal data class PaymentProviderResponse(val body: ExternalSysResponse, val status: Int) {
    val isTimeout: Boolean
        get() = status == 408 && !body.result && body.message == "Timeout"
}

internal fun isPaymentRequestTimeout(error: Exception): Boolean =
    error is HttpTimeoutException
