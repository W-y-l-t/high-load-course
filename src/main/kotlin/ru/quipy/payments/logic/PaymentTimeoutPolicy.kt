package ru.quipy.payments.logic

import java.time.Duration

internal class PaymentTimeoutPolicy(
    averageProcessingTime: Duration,
    serverTimeoutMillis: Long?,
    callTimeoutMillis: Long?,
) {
    // Allow for scheduling delays at the provider.
    private val marginMillis = maxOf(300L, averageProcessingTime.toMillis() / 10)
    val maxServerTimeout: Duration = serverTimeoutMillis?.let(Duration::ofMillis)
        ?: averageProcessingTime.multipliedBy(2).plusMillis(marginMillis)
    val maxCallTimeout: Duration = callTimeoutMillis?.let(Duration::ofMillis) ?: maxServerTimeout
    private val responseBudget = maxCallTimeout.minus(maxServerTimeout)

    init {
        require(maxServerTimeout.toMillis() > 0 && responseBudget.toMillis() >= 0) {
            "Call timeout must be greater than or equal to the positive server timeout"
        }
    }

    fun latestStart(deadline: Long): Long = deadline - responseBudget.toMillis()

    fun callTimeout(remainingMillis: Long): Duration = minOf(maxCallTimeout, Duration.ofMillis(remainingMillis))

    fun providerTimeout(callTimeout: Duration): Duration = callTimeout.minus(responseBudget)
}
