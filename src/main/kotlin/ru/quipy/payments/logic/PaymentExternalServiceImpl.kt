package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.MeterRegistry
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.payments.logic.PaymentOutcome.*
import java.net.ConnectException
import java.net.URI
import java.net.URLEncoder
import java.net.http.HttpClient
import java.net.http.HttpConnectTimeoutException
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.nio.charset.StandardCharsets
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CancellationException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executor
import java.util.concurrent.Executors
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

class PaymentExternalSystemAdapterImpl(
    private val account: PaymentAccountProperties,
    private val client: HttpClient,
    paymentProviderHostPort: String,
    token: String,
    meterRegistry: MeterRegistry,
    maxConcurrentCalls: Int,
    serverTimeoutMillis: Long?,
    callTimeoutMillis: Long?,
) : PaymentExternalSystemAdapter {
    companion object {
        private val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapterImpl::class.java)
        private val mapper = ObjectMapper().registerKotlinModule()
        private val rateWindow = Duration.ofSeconds(1)
        private val retryBackoffMillis = longArrayOf(200, 400, 800)

        private fun encode(value: String) = URLEncoder.encode(value, StandardCharsets.UTF_8)
    }

    private val endpoint = "http://$paymentProviderHostPort/external/process" +
        "?serviceName=${encode(account.serviceName)}&accountName=${encode(account.accountName)}&token=${encode(token)}"
    private val timeouts = PaymentTimeoutPolicy(account.averageProcessingTime, serverTimeoutMillis, callTimeoutMillis)
    private val concurrencyLimit = minOf(account.parallelRequests, maxConcurrentCalls)
    private val window = Semaphore(concurrencyLimit)
    private val requestRateLimiter = SlidingWindowRateLimiter(account.rateLimitPerSec.toLong(), rateWindow)
    private val outboundRateLimiter = SlidingWindowRateLimiter(account.rateLimitPerSec.toLong(), rateWindow)
    private val metrics = PaymentAccountMetrics(account, meterRegistry, timeouts, concurrencyLimit)
    private val dispatcher = Executors.newSingleThreadScheduledExecutor(NamedThreadFactory("dispatch-${account.accountName}"))
    private val activeCalls = ConcurrentHashMap.newKeySet<CompletableFuture<HttpResponse<ByteArray>>>()
    private val averageMillis = account.averageProcessingTime.toMillis().coerceAtLeast(1)
    private val throughputPerMillis = minOf(account.rateLimitPerSec / 1000.0, concurrencyLimit.toDouble() / averageMillis)

    override fun admissionCapacity(deadline: Long, now: Long): Int {
        if (deadline <= now || concurrencyLimit <= 0) return 0
        val waitMillis = timeouts.latestStart(deadline) - now - averageMillis
        if (waitMillis <= 0) return 0
        return (waitMillis * throughputPerMillis).toInt().coerceAtLeast(1)
    }

    override fun tryAdmit(): Boolean = requestRateLimiter.tick()

    override fun performPayment(paymentId: UUID, amount: Int, deadline: Long): CompletableFuture<PaymentResult> {
        val payment = Payment(paymentId, amount, deadline)
        return attempt(payment, retries = 0, delayMillis = 0).exceptionally { error ->
            logger.error("Failed to dispatch payment {}", paymentId, error)
            payment.result(PROCESSING_ERROR)
        }
    }

    private fun attempt(payment: Payment, retries: Int, delayMillis: Long): CompletableFuture<PaymentResult> {
        val queuedAt = System.nanoTime()
        val start = Executor { task -> dispatcher.schedule(task, delayMillis, TimeUnit.MILLISECONDS) }
        return CompletableFuture.completedFuture(payment)
            .thenComposeAsync({ dispatch(it, retries > 0, queuedAt) }, start)
            .thenCompose { result ->
                val delay = retryDelay(result.outcome, retries)
                if (delay == null || now() + delay >= timeouts.latestStart(payment.deadline)) {
                    CompletableFuture.completedFuture(result)
                } else {
                    attempt(payment, retries + 1, delay)
                }
            }
    }

    private fun retryDelay(outcome: PaymentOutcome, retries: Int): Long? {
        val backoff = retryBackoffMillis.getOrNull(retries) ?: return null
        return when (outcome) {
            TEMPORARY_ERROR, PROVIDER_TIMEOUT -> 0L
            CONNECTION_FAILED, PROVIDER_RATE_LIMIT -> backoff
            else -> null
        }
    }

    // Only this account's dispatcher waits for permits. HTTP completion releases the slot independently.
    private fun dispatch(payment: Payment, isRetry: Boolean, queuedAt: Long): CompletableFuture<PaymentResult> {
        val latestStart = timeouts.latestStart(payment.deadline)
        if (dispatcher.isShutdown) return payment.skip(PROCESSING_CANCELLED)
        if (!window.tryAcquire(latestStart - now(), TimeUnit.MILLISECONDS)) {
            return payment.skip(DEADLINE)
        }
        val response = try {
            if (outboundRateLimiter.tryTickBefore(latestStart)) send(payment, isRetry, queuedAt)
            else payment.skip(DEADLINE)
        } catch (e: Exception) {
            CompletableFuture.failedFuture(e)
        }
        return response.whenComplete { _, _ -> window.release() }
    }

    private fun send(payment: Payment, isRetry: Boolean, queuedAt: Long): CompletableFuture<PaymentResult> {
        if (dispatcher.isShutdown) return payment.skip(PROCESSING_CANCELLED)
        val sentAt = now()
        val callTimeout = timeouts.callTimeout(payment.deadline - sentAt)
        val providerTimeout = timeouts.providerTimeout(callTimeout)
        if (providerTimeout.toMillis() <= 0) return payment.skip(DEADLINE)
        val uri = URI.create("$endpoint&transactionId=${payment.transactionId}&paymentId=${payment.id}" +
            "&amount=${payment.amount}&timeout=$providerTimeout")
        val request = HttpRequest.newBuilder(uri)
            .timeout(callTimeout)
            .POST(HttpRequest.BodyPublishers.noBody())
            .build()

        val startedAt = System.nanoTime()
        val call = client.sendAsync(request, HttpResponse.BodyHandlers.ofByteArray())
        metrics.started(isRetry, startedAt - queuedAt)
        activeCalls.add(call)
        if (dispatcher.isShutdown) call.cancel(true)

        // Keep a handle to the original exchange so a stalled response body can be cancelled too.
        return call.copy().orTimeout(callTimeout.toMillis(), TimeUnit.MILLISECONDS)
            .thenApply { payment.result(decodeResponse(payment, it), sentAt) }
            .exceptionally { failure ->
                val cause = if (failure is CompletionException) failure.cause else failure
                if (cause is TimeoutException) call.cancel(true)
                val outcome = when (cause) {
                    is ConnectException, is HttpConnectTimeoutException -> CONNECTION_FAILED
                    is HttpTimeoutException, is TimeoutException -> CLIENT_TIMEOUT
                    is CancellationException -> PROCESSING_CANCELLED
                    else -> RESPONSE_ERROR
                }
                logger.debug("Payment {} failed: {}", payment.id, outcome)
                payment.result(outcome, sentAt)
            }
            .whenComplete { result, _ ->
                activeCalls.remove(call)
                metrics.finished(result?.outcome ?: RESPONSE_ERROR, System.nanoTime() - startedAt)
            }
    }

    private fun decodeResponse(payment: Payment, response: HttpResponse<ByteArray>): PaymentOutcome {
        val body = mapper.readValue(response.body(), ExternalSysResponse::class.java)
        if (body.transactionId != payment.transactionId.toString() || body.paymentId != payment.id.toString()) {
            return RESPONSE_ERROR
        }
        val status = response.statusCode()
        return when {
            body.result -> if (status in 200..299) SUCCESS else RESPONSE_ERROR
            status == 408 && body.message == "Timeout" -> PROVIDER_TIMEOUT
            status == 429 || status == 509 -> PROVIDER_RATE_LIMIT
            status >= 500 -> RESPONSE_ERROR
            body.message?.contains("Rate limit", ignoreCase = true) == true -> PROVIDER_RATE_LIMIT
            body.message == "Temporary error" -> TEMPORARY_ERROR
            else -> PROVIDER_REJECTED
        }
    }

    override fun close() {
        dispatcher.shutdown()
        activeCalls.forEach { it.cancel(true) }
    }

    override fun price() = account.price
    override fun isEnabled() = account.enabled

    private class Payment(val id: UUID, val amount: Int, val deadline: Long) {
        val transactionId = UUID.randomUUID()

        fun result(outcome: PaymentOutcome, sentAt: Long? = null) = PaymentResult(transactionId, outcome, sentAt)

        fun skip(outcome: PaymentOutcome) = CompletableFuture.completedFuture(result(outcome))
    }
}

fun now() = System.currentTimeMillis()
