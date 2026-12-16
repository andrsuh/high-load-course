package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Tag
import io.micrometer.core.instrument.Timer
import io.micrometer.core.instrument.binder.jvm.ExecutorServiceMetrics
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.LeakingBucketRateLimiter
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.common.utils.OngoingWindow
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.io.IOException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.time.Duration
import java.util.*
import java.util.concurrent.CompletionException
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    private val meterRegistry: MeterRegistry,
    attemptTimeout: Duration? = null,
) : PaymentExternalSystemAdapter {

    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val mapper = ObjectMapper().registerKotlinModule()

        const val PROCESSING_TIME = 2.0
        const val INBOUND_RATE_FACTOR = 0.9
        const val RETRY_AFTER_MILLIS = 100L
        const val MAX_ATTEMPTS = 4
        const val BASE_BACKOFF_MILLIS = 50L
        const val CLIENT_TIMEOUT_MARGIN_MILLIS = 100L
        const val RATE_LIMIT_WINDOW_MARGIN_MILLIS = 50L
        const val RESPONSE_THREADS = 64
        const val HTTP_CLIENT_THREADS = 16

        val RETRIABLE_CODES = setOf(408, 429, 500, 502, 503, 504)
    }

    private class ProviderResponse(val code: Int, val body: String?, val retryAfter: String?)

    override fun tryAccept(deadline: Long): Long? {
        val waitSeconds = (deadline - now() - processingBudgetMillis) / 1000
        if (waitSeconds >= 0 && inboundRateLimiter.tryAcquire(inboundRate * (waitSeconds + 1))) return null
        return now() + RETRY_AFTER_MILLIS
    }

    override fun releaseAccepted() {
        inboundRateLimiter.leak()
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val attemptTimeoutMillis = attemptTimeout?.toMillis()?.also {
        require(it > 0) { "Attempt timeout for $accountName must be at least 1 ms" }
    }
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests

    private val responseExecutor = Executors.newFixedThreadPool(
        RESPONSE_THREADS,
        NamedThreadFactory("provider-response-$accountName")
    )

    private val retryScheduler = ScheduledThreadPoolExecutor(
        1,
        NamedThreadFactory("provider-retry-$accountName")
    )

    private val httpClientExecutor = Executors.newFixedThreadPool(
        HTTP_CLIENT_THREADS,
        NamedThreadFactory("provider-http-$accountName")
    )

    private val client = HttpClient.newBuilder()
        .version(HttpClient.Version.HTTP_2)
        .connectTimeout(Duration.ofSeconds(5))
        .executor(httpClientExecutor)
        .build()

    private val rateLimiter = SlidingWindowRateLimiter(
        rate = rateLimitPerSec.toLong(),
        window = Duration.ofMillis(1000 + RATE_LIMIT_WINDOW_MARGIN_MILLIS),
    )

    private val ongoingWindow = OngoingWindow(parallelRequests)

    private val outgoingQueue = ReentrantLock(true)

    private val inboundRate = rateLimitPerSec * INBOUND_RATE_FACTOR

    private val inboundRateLimiter = LeakingBucketRateLimiter()

    private val processingBudgetMillis = (requestAverageProcessingTime.toMillis() * PROCESSING_TIME).toLong()

    private val outgoingRequests = Counter.builder("shop.provider.requests")
        .tag("account", accountName)
        .register(meterRegistry)

    private val droppedPayments = Counter.builder("shop.payments.dropped")
        .tag("account", accountName)
        .register(meterRegistry)

    private val retriedRequests = Counter.builder("shop.provider.retries")
        .description("Repeat payment calls started by the application")
        .tag("account", accountName)
        .register(meterRegistry)

    private val attemptDuration = Timer.builder("shop.provider.attempt.duration")
        .description("Duration of an individual HTTP call to the payment provider")
        .tag("account", accountName)
        .publishPercentileHistogram()
        .withRegistry(meterRegistry)

    private val responseDuration = attemptDuration.withTags("outcome", "response")
    private val timeoutDuration = attemptDuration.withTags("outcome", "timeout")
    private val ioErrorDuration = attemptDuration.withTags("outcome", "io_error")

    init {
        bindExecutorMetrics(responseExecutor, "provider-response-$accountName")
        bindExecutorMetrics(retryScheduler, "provider-retry-$accountName")
        bindExecutorMetrics(httpClientExecutor, "provider-http-$accountName")
        meterRegistry.gauge("shop.provider.inflight", listOf(Tag.of("account", accountName)), ongoingWindow) {
            (parallelRequests - it.availablePermits()).toDouble()
        }
    }

    override fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        logger.debug("[$accountName] Submitting payment request for payment $paymentId")
        submitAttempt(paymentId, amount, paymentStartedAt, deadline, attempt = 0, accepted = true)
    }

    private fun submitAttempt(
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long,
        attempt: Int,
        accepted: Boolean,
    ) {
        var holdsInbound = accepted
        try {
            if (attempt > 0 && deadline - now() < requestAverageProcessingTime.toMillis()) {
                logger.warn("[$accountName] No time left to retry payment $paymentId after $attempt attempts")
                return
            }

            val transactionId = UUID.randomUUID()

            paymentESService.update(paymentId) {
                it.logSubmission(success = true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
            }

            logger.debug("[$accountName] Submit: $paymentId , txId: $transactionId, attempt: ${attempt + 1}")

            if (deadline - now() < requestAverageProcessingTime.toMillis()) {
                droppedPayments.increment()
                paymentESService.update(paymentId) {
                    it.logProcessing(false, now(), transactionId, reason = "Deadline cannot be met.")
                }
                return
            }

            outgoingQueue.withLock { rateLimiter.tickBlocking() }
            if (holdsInbound) {
                inboundRateLimiter.leak()
                holdsInbound = false
            }

            sendAttempt(paymentId, transactionId, amount, deadline, attempt) { retryAfter ->
                scheduleRetry(paymentId, amount, paymentStartedAt, deadline, attempt + 1, retryAfter)
            }
        } catch (e: Exception) {
            logger.error("[$accountName] Payment submission failed for payment $paymentId", e)
        } finally {
            if (holdsInbound) inboundRateLimiter.leak()
        }
    }

    private fun scheduleRetry(
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long,
        attempt: Int,
        retryAfter: Long,
    ) {
        if (attempt >= MAX_ATTEMPTS) {
            logger.warn("[$accountName] Retry limit ($MAX_ATTEMPTS) reached for payment $paymentId")
            return
        }

        val delay = maxOf(retryAfter, BASE_BACKOFF_MILLIS shl (attempt - 1))
        if (now() + delay + requestAverageProcessingTime.toMillis() > deadline) {
            logger.warn("[$accountName] No time left to retry payment $paymentId after $attempt attempts")
            return
        }

        retryScheduler.schedule({
            responseExecutor.execute {
                submitAttempt(paymentId, amount, paymentStartedAt, deadline, attempt, accepted = false)
            }
        }, delay, TimeUnit.MILLISECONDS)
    }

    private fun sendAttempt(
        paymentId: UUID,
        transactionId: UUID,
        amount: Int,
        deadline: Long,
        attempt: Int,
        onRetry: (Long) -> Unit,
    ) {
        ongoingWindow.acquire()

        val timeLeft = deadline - now()
        if (timeLeft <= 0) {
            ongoingWindow.release()
            paymentESService.update(paymentId) {
                it.logProcessing(false, now(), transactionId, reason = "Deadline exceeded before request.")
            }
            return
        }

        outgoingRequests.increment()
        if (attempt > 0) retriedRequests.increment()

        val providerTimeout = Duration.ofMillis(minOf(timeLeft, attemptTimeoutMillis ?: timeLeft))
        val clientTimeoutMillis = providerTimeout.toMillis() + CLIENT_TIMEOUT_MARGIN_MILLIS
        val callTimeoutMillis = if (attemptTimeoutMillis == null) clientTimeoutMillis else minOf(timeLeft, clientTimeoutMillis)

        val request = HttpRequest.newBuilder()
            .uri(URI("http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount&timeout=$providerTimeout"))
            .timeout(Duration.ofMillis(callTimeoutMillis))
            .POST(HttpRequest.BodyPublishers.noBody())
            .build()

        val sample = Timer.start(meterRegistry)
        client.sendAsync(request, HttpResponse.BodyHandlers.ofString())
            .whenComplete { _, _ -> ongoingWindow.release() }
            .handleAsync({ response, error ->
                try {
                    val retryAfter = if (error == null) {
                        sample.stop(responseDuration)
                        handleResponse(paymentId, transactionId, response)
                    } else {
                        handleError(paymentId, transactionId, sample, unwrap(error))
                    }
                    if (retryAfter != null) onRetry(retryAfter)
                } catch (e: Exception) {
                    logger.error("[$accountName] Failed to handle provider response for payment $paymentId", e)
                }
            }, responseExecutor)
    }

    private fun handleResponse(paymentId: UUID, transactionId: UUID, httpResponse: HttpResponse<String>): Long? {
        val response = ProviderResponse(
            httpResponse.statusCode(),
            httpResponse.body(),
            httpResponse.headers().firstValue("Retry-After").orElse(null)
        )
        val rawBody = response.body
        val body = try {
            mapper.readValue(rawBody, ExternalSysResponse::class.java)
        } catch (e: Exception) {
            logger.error("[$accountName] [ERROR] Payment processed for txId: $transactionId, payment: $paymentId, result code: ${response.code}, reason: $rawBody")
            ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, e.message)
        }

        logger.debug("[$accountName] Payment processed for txId: $transactionId, payment: $paymentId, succeeded: ${body.result}, message: ${body.message}")

        // Здесь мы обновляем состояние оплаты в зависимости от результата в базе данных оплат.
        // Это требуется сделать ВО ВСЕХ ИСХОДАХ (успешная оплата / неуспешная / ошибочная ситуация)
        paymentESService.update(paymentId) {
            it.logProcessing(body.result, now(), transactionId, reason = body.message)
        }

        if (body.result) return null

        return when {
            response.code == 200 -> 0
            response.code == 429 -> parseRetryAfterMillis(response.retryAfter)
            response.code in RETRIABLE_CODES -> 0
            else -> null
        }
    }

    private fun handleError(paymentId: UUID, transactionId: UUID, sample: Timer.Sample, e: Throwable): Long? {
        return when (e) {
            is HttpTimeoutException -> {
                sample.stop(timeoutDuration)
                logger.error("[$accountName] Payment timeout for txId: $transactionId, payment: $paymentId")
                paymentESService.update(paymentId) {
                    it.logProcessing(false, now(), transactionId, reason = "Request timeout.")
                }
                0
            }

            is IOException -> {
                sample.stop(ioErrorDuration)
                logger.error("[$accountName] Payment failed (IO) for txId: $transactionId, payment: $paymentId", e)
                paymentESService.update(paymentId) {
                    it.logProcessing(false, now(), transactionId, reason = e.message)
                }
                0
            }

            else -> {
                sample.stop(ioErrorDuration)
                logger.error("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId", e)
                paymentESService.update(paymentId) {
                    it.logProcessing(false, now(), transactionId, reason = e.message)
                }
                null
            }
        }
    }

    private fun bindExecutorMetrics(executor: ExecutorService, name: String) {
        ExecutorServiceMetrics(executor, name, emptyList()).bindTo(meterRegistry)
    }

    private fun unwrap(e: Throwable): Throwable =
        if (e is CompletionException && e.cause != null) e.cause!! else e

    private fun parseRetryAfterMillis(header: String?): Long =
        header?.trim()?.toDoubleOrNull()?.let { (it * 1000).toLong() } ?: 0L

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

}

public fun now() = System.currentTimeMillis()
