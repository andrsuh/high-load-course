package ru.quipy.payments.config

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.binder.jvm.ExecutorServiceMetrics
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import ru.quipy.common.utils.CallerBlockingRejectedExecutionHandler
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.logic.*
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.util.*
import java.util.concurrent.ExecutorService
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit


@Configuration
@EnableConfigurationProperties(PaymentTimeoutProperties::class)
class PaymentAccountsConfig {
    companion object {
        private val javaClient = HttpClient.newBuilder().build()
        private val mapper = ObjectMapper().registerKotlinModule().registerModules(JavaTimeModule())

        private const val executorStackSizeBytes = 256L * 1024

        private const val executorPoolSize = 64
        private const val callbackPoolSize = 32
        private const val executorQueueCapacity = 50_000
    }

    @Value("\${payment.hostPort}")
    lateinit var paymentProviderHostPort: String

    @Value("\${payment.service-name}")
    lateinit var serviceName: String

    @Value("\${payment.token}")
    lateinit var token: String

    @Value("#{'\${payment.accounts}'.split(',')}")
    lateinit var allowedAccounts: List<String>

    @Bean
    fun accountProperties(timeouts: PaymentTimeoutProperties): List<PaymentAccountProperties> {
        val request = HttpRequest.newBuilder()
            .uri(URI("http://${paymentProviderHostPort}/external/accounts?serviceName=$serviceName&token=$token"))
            .GET()
            .build()

        val resp = javaClient.send(request, HttpResponse.BodyHandlers.ofString())

        println("\nPayment accounts list:")
        println("Payment timeouts: ${timeouts.timeout}")
        return mapper.readValue<List<PaymentAccountProperties>>(
            resp.body(),
            mapper.typeFactory.constructCollectionType(List::class.java, PaymentAccountProperties::class.java)
        )
            .filter { it.accountName in allowedAccounts }
            .map { it.copy(enabled = true) }
            .onEach(::println)
    }

    @Bean
    fun paymentExecutor(meterRegistry: MeterRegistry): ExecutorService {
        println("Payment executor pool size: $executorPoolSize, queue capacity: $executorQueueCapacity")
        return ExecutorServiceMetrics.monitor(
            meterRegistry,
            ThreadPoolExecutor(
                executorPoolSize,
                executorPoolSize,
                0L,
                TimeUnit.MILLISECONDS,
                LinkedBlockingQueue(executorQueueCapacity),
                NamedThreadFactory("payment-submission-executor", executorStackSizeBytes),
                CallerBlockingRejectedExecutionHandler()
            ),
            "payment-submission-executor",
        )
    }

    @Bean
    fun paymentRetryScheduler(): ScheduledExecutorService {
        return ScheduledThreadPoolExecutor(2, NamedThreadFactory("payment-retry-scheduler", executorStackSizeBytes))
    }

    @Bean
    fun paymentCallbackExecutor(meterRegistry: MeterRegistry): ExecutorService {
        return ExecutorServiceMetrics.monitor(
            meterRegistry,
            ThreadPoolExecutor(
                callbackPoolSize,
                callbackPoolSize,
                0L,
                TimeUnit.MILLISECONDS,
                LinkedBlockingQueue(),
                NamedThreadFactory("payment-callback-executor", executorStackSizeBytes)
            ),
            "payment-callback-executor",
        )
    }

    @Bean
    fun accountAdapters(
        accountProperties: List<PaymentAccountProperties>,
        paymentService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
        meterRegistry: MeterRegistry,
        timeouts: PaymentTimeoutProperties,
        paymentRetryScheduler: ScheduledExecutorService,
        paymentCallbackExecutor: ExecutorService,
    ): List<PaymentExternalSystemAdapter> {
        return accountProperties.map {
            PaymentExternalSystemAdapterImpl(
                it,
                paymentService,
                paymentProviderHostPort,
                token,
                meterRegistry,
                timeouts,
                paymentRetryScheduler,
                paymentCallbackExecutor
            )
        }
    }
}
