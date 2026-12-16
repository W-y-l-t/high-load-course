package ru.quipy.payments.config

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.MeterRegistry
import jakarta.annotation.PreDestroy
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.payments.logic.PaymentAccountProperties
import ru.quipy.payments.logic.PaymentExternalSystemAdapter
import ru.quipy.payments.logic.PaymentExternalSystemAdapterImpl
import java.net.URI
import java.net.URLEncoder
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.charset.StandardCharsets
import java.time.Duration
import java.util.concurrent.Executors

@Configuration
class PaymentAccountsConfig {
    private val logger = LoggerFactory.getLogger(PaymentAccountsConfig::class.java)
    private val httpExecutor = Executors.newFixedThreadPool(
        Runtime.getRuntime().availableProcessors().coerceIn(2, 8),
        NamedThreadFactory("payment-http"),
    )
    private val client = HttpClient.newBuilder()
        .executor(httpExecutor)
        .connectTimeout(Duration.ofSeconds(5))
        .version(HttpClient.Version.HTTP_2)
        .build()
    private val mapper = ObjectMapper().registerKotlinModule().registerModule(JavaTimeModule())

    @Value("\${payment.hostPort}")
    lateinit var paymentProviderHostPort: String

    @Value("\${payment.service-name}")
    lateinit var serviceName: String

    @Value("\${payment.token}")
    lateinit var token: String

    @Value("#{'\${payment.accounts}'.split(',')}")
    lateinit var allowedAccounts: List<String>

    @Value("\${payment.provider.max-concurrent-calls}")
    var maxConcurrentCalls: Int = 0

    @Value("\${payment.provider.server-timeout-ms}")
    private var serverTimeoutMillis: Long? = null

    @Value("\${payment.provider.call-timeout-ms}")
    private var callTimeoutMillis: Long? = null

    @Bean
    fun accountAdapters(meterRegistry: MeterRegistry): List<PaymentExternalSystemAdapter> {
        require(maxConcurrentCalls > 0) { "Payment HTTP concurrency must be positive" }
        val service = URLEncoder.encode(serviceName, StandardCharsets.UTF_8)
        val key = URLEncoder.encode(token, StandardCharsets.UTF_8)
        val request = HttpRequest.newBuilder()
            .uri(URI("http://$paymentProviderHostPort/external/accounts?serviceName=$service&token=$key"))
            .timeout(Duration.ofSeconds(10))
            .GET()
            .build()

        val response = client.send(request, HttpResponse.BodyHandlers.ofByteArray())
        check(response.statusCode() == 200) { "Failed to fetch payment accounts, HTTP ${response.statusCode()}" }
        val allowed = allowedAccounts.map { it.trim() }.toSet()
        val accounts = mapper.readValue(response.body(), Array<PaymentAccountProperties>::class.java)
            .filter { it.enabled && it.accountName in allowed }
        logger.info("Payment accounts over {}: {}", response.version(), accounts)

        return accounts.map {
            PaymentExternalSystemAdapterImpl(
                it,
                client,
                paymentProviderHostPort,
                token,
                meterRegistry,
                maxConcurrentCalls,
                serverTimeoutMillis,
                callTimeoutMillis,
            )
        }
    }

    @PreDestroy
    fun stop() = httpExecutor.shutdown()
}
