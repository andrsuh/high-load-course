package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withTimeoutOrNull
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.RequestMetrics
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.payments.api.PaymentOutcome
import java.io.IOException
import java.net.ConnectException
import java.net.URI
import java.net.URLEncoder
import java.net.http.HttpClient
import java.net.http.HttpConnectTimeoutException
import java.net.http.HttpTimeoutException
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.charset.StandardCharsets
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException

class PaymentExternalSystemAdapterImpl(
    private val account: PaymentAccountProperties,
    private val client: HttpClient,
    paymentProviderHostPort: String,
    token: String,
    meterRegistry: MeterRegistry,
    maxConcurrentCalls: Int,
    bulkEnabled: Boolean = false,
) : PaymentExternalSystemAdapter {
    companion object {
        private val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapterImpl::class.java)
        private val mapper = ObjectMapper().registerKotlinModule()
        private val rateWindow = Duration.ofSeconds(1)
        private const val MAX_ATTEMPTS = 4

        private fun encode(value: String) = URLEncoder.encode(value, StandardCharsets.UTF_8)
    }

    private val endpoint = "http://$paymentProviderHostPort/external/process" +
        "?serviceName=${encode(account.serviceName)}&accountName=${encode(account.accountName)}&token=${encode(token)}"
    private val timeoutPolicy = PaymentTimeoutPolicy(account.averageProcessingTime)
    private val concurrencyLimit = minOf(account.parallelRequests, maxConcurrentCalls)
    private val concurrentRequests = Semaphore(concurrencyLimit)
    private val accountMetrics = PaymentAccountMetrics(account, meterRegistry, timeoutPolicy, concurrencyLimit)
    private val requestMetrics = RequestMetrics(meterRegistry)
    private val ingressLimiter = SlidingWindowRateLimiter(account.rateLimitPerSec.toLong(), rateWindow)
    private val requestRateLimiter = SlidingWindowRateLimiter(account.rateLimitPerSec.toLong(), rateWindow)
    private val throughputPerMillis = minOf(
        account.rateLimitPerSec.toDouble() / 1000,
        concurrencyLimit.toDouble() / account.averageProcessingTime.toMillis().coerceAtLeast(1),
    )
    private val activeCalls = ConcurrentHashMap.newKeySet<CompletableFuture<HttpResponse<String>>>()
    private val closed = AtomicBoolean()
    private val bulkDispatcher = if (bulkEnabled) {
        PaymentBulkDispatcher(
            account,
            "http://$paymentProviderHostPort/external/process/bulk?token=${encode(token)}",
            timeoutPolicy,
            mapper,
            requestMetrics,
            meterRegistry,
            concurrencyLimit,
            ::executeWithinTimeout,
        )
    } else {
        null
    }

    override fun admissionCapacity(deadline: Long, now: Long): Int =
        ((deadline - now - account.averageProcessingTime.toMillis()) * throughputPerMillis)
            .toInt().coerceAtLeast(0)

    override fun tryAdmit(): Boolean = ingressLimiter.tick()

    override suspend fun performPayment(
        paymentId: UUID,
        transactionId: UUID,
        amount: Int,
        deadline: Long,
    ): PaymentResult {
        var result = PaymentResult(PaymentOutcome.FAILED, null, "deadline")
        var retryDelayMillis = 200L
        repeat(MAX_ATTEMPTS) { attempt ->
            val outcome = performAttempt(paymentId, transactionId, amount, deadline, attempt > 0) ?: return result
            result = outcome
            when (outcome.reason) {
                "provider_timeout", "temporary_error" -> Unit
                "provider_rate_limit", "connection_failed" -> {
                    if (deadline - now() <= retryDelayMillis) return result
                    delay(retryDelayMillis)
                    retryDelayMillis = (retryDelayMillis * 2).coerceAtMost(2_000)
                }
                else -> return result
            }
        }
        return result
    }

    private suspend fun performAttempt(
        paymentId: UUID,
        transactionId: UUID,
        amount: Int,
        deadline: Long,
        isRetry: Boolean,
    ): PaymentResult? {
        val queuedAt = System.nanoTime()
        var acquired = false
        try {
            withTimeoutOrNull(deadline - now()) {
                concurrentRequests.acquire()
                acquired = true
                while (!requestRateLimiter.tick()) delay(requestRateLimiter.millisUntilPermit().coerceAtLeast(1))
            } ?: return null

            val remainingMillis = deadline - now()
            if (remainingMillis <= 0) return null
            val timeout = timeoutPolicy.providerTimeout(remainingMillis)
            val bulk = bulkDispatcher
            val request = if (bulk == null) {
                val uri = URI.create("$endpoint&transactionId=$transactionId&paymentId=$paymentId&amount=$amount&timeout=$timeout")
                HttpRequest.newBuilder(uri)
                    .timeout(timeout)
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build()
            } else {
                null
            }
            var sentAt = now()
            var startedAt = System.nanoTime()
            var submitted = request != null
            if (submitted) accountMetrics.recordAdmissionWait(startedAt - queuedAt)
            try {
                val response = accountMetrics.observeRequest(isRetry) {
                    if (bulk != null) {
                        val payment = PaymentBulkDispatcher.Payment(transactionId, paymentId, amount)
                        val reply = bulk.submit(payment, deadline) ?: return@observeRequest null
                        sentAt = reply.sentAt
                        startedAt = reply.startedAtNanos
                        submitted = true
                        accountMetrics.recordAdmissionWait(startedAt - queuedAt)
                        reply.response.getOrThrow()
                    } else {
                        requestMetrics.paymentOutgoing.increment()
                        val raw = executeWithinTimeout(checkNotNull(request), timeout)
                        val body = mapper.readValue(raw.body(), ExternalSysResponse::class.java)
                        if (body.transactionId != transactionId.toString() || body.paymentId != paymentId.toString()) {
                            throw IOException("Provider response identifiers do not match")
                        }
                        PaymentProviderResponse(body, raw.statusCode())
                    }
                } ?: return null
                val reason = when {
                    response.status in 200..299 && response.body.result -> "success"
                    response.status >= 500 -> "response_unknown"
                    response.isTimeout -> "provider_timeout"
                    response.body.message?.contains("Rate limit", ignoreCase = true) == true -> "provider_rate_limit"
                    response.body.message == "Temporary error" -> "temporary_error"
                    else -> "provider_rejected"
                }
                val outcome = when (reason) {
                    "success" -> PaymentOutcome.SUCCESS
                    "response_unknown" -> PaymentOutcome.UNKNOWN
                    else -> PaymentOutcome.FAILED
                }
                return PaymentResult(outcome, transactionId, reason, sentAt)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                if (e is HttpConnectTimeoutException || e is ConnectException) {
                    return PaymentResult(PaymentOutcome.FAILED, transactionId, "connection_failed")
                }
                val reason = if (isPaymentRequestTimeout(e)) "client_timeout_unknown" else "response_unknown"
                logger.debug("Payment request failed, payment={}, txId={}, reason={}", paymentId, transactionId, reason, e)
                return PaymentResult(PaymentOutcome.UNKNOWN, transactionId, reason, sentAt)
            } finally {
                if (submitted) {
                    requestMetrics.served.increment()
                    accountMetrics.recordResponseTime(System.nanoTime() - startedAt)
                }
            }
        } finally {
            if (acquired) concurrentRequests.release()
        }
    }

    private suspend fun executeWithinTimeout(request: HttpRequest, timeout: Duration): HttpResponse<String> =
        withTimeoutOrNull(timeout.toMillis()) { execute(request) }
            ?: throw HttpTimeoutException("Payment request timed out")

    private suspend fun execute(request: HttpRequest): HttpResponse<String> =
        suspendCancellableCoroutine { continuation ->
            if (closed.get()) {
                continuation.resumeWithException(IOException("Payment adapter is closed"))
                return@suspendCancellableCoroutine
            }
            val call = client.sendAsync(request, HttpResponse.BodyHandlers.ofString())
            activeCalls.add(call)
            continuation.invokeOnCancellation { call.cancel(true) }
            call.whenComplete { response, failure ->
                activeCalls.remove(call)
                if (failure == null) continuation.resume(response)
                else continuation.resumeWithException((failure as? java.util.concurrent.CompletionException)?.cause ?: failure)
            }
            if (closed.get()) call.cancel(true)
        }

    override fun close() {
        closed.set(true)
        bulkDispatcher?.close()
        activeCalls.forEach { it.cancel(true) }
    }

    override fun price() = account.price
    override fun isEnabled() = account.enabled
}

fun now() = System.currentTimeMillis()
