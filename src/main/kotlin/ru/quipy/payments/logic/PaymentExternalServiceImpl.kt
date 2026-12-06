package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.*
import kotlinx.coroutines.sync.Semaphore
import okhttp3.*
import okhttp3.EventListener
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.RequestBody.Companion.toRequestBody
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.RequestMetrics
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.io.InterruptedIOException
import java.net.SocketTimeoutException
import java.time.Duration
import java.util.*
import java.util.concurrent.TimeUnit
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    meterRegistry: MeterRegistry,
    private val timeoutPolicy: PaymentTimeoutPolicy,
) : PaymentExternalSystemAdapter {

    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val emptyBody = ByteArray(0).toRequestBody()
        val mapper = ObjectMapper().registerKotlinModule()
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val concurrentRequests = Semaphore(properties.parallelRequests.also {
        require(it > 0) { "Parallel requests must be positive" }
    })
    private val accountMetrics = PaymentAccountMetrics(properties, meterRegistry, timeoutPolicy)
    private val requestMetrics = RequestMetrics(meterRegistry)
    private val requestRateLimiter = SlidingWindowRateLimiter(
        rateLimitPerSec.toLong(),
        Duration.ofMillis(1050),
        prioritizeDeadline = true,
    )
    private val coroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val client = OkHttpClient.Builder()
        .retryOnConnectionFailure(false)
        .followRedirects(false)
        .connectionPool(ConnectionPool(properties.parallelRequests * 2, 5, TimeUnit.MINUTES))
        .dispatcher(Dispatcher().apply {
            maxRequests = 500 // properties.parallelRequests * 2
            maxRequestsPerHost = 500 // properties.parallelRequests * 2
        })
        .eventListener(object : EventListener() {
            override fun requestHeadersStart(call: Call) {
                call.request().tag(Transmission::class.java)?.headersStarted = true
            }
        })
        .build()

//    init {
//        coroutineScope.launch {
//            while (isActive) {
//                delay(5_000)
//                logger.info(
//                    "[{}] STATE permits={} okhttp_running={} okhttp_ready={}",
//                    accountName,
//                    concurrentRequests.availablePermits,
//                    client.dispatcher.runningCallsCount(),
//                    client.dispatcher.queuedCallsCount(),
//                )
//            }
//        }
//    }

    private class Transmission {
        var headersStarted = false
    }

    override fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        coroutineScope.launch {
            performPayment(paymentId, amount, paymentStartedAt, deadline)
        }
    }

    private suspend fun performPayment(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        val latestStart = timeoutPolicy.latestStart(deadline)
        logger.debug("[{}] START payment={} budget={}ms latestStart-now={}ms callMillis={}ms",
            accountName, paymentId, deadline - now(), latestStart - now(), timeoutPolicy.callMillis)
        for (attempt in 0 until timeoutPolicy.maxAttempts) {
            if (!currentCoroutineContext().isActive) return
            if (attempt > 0 && now() >= latestStart) {
                logger.warn("[{}] DEADLINE_EXCEEDED latestStart-now={}ms", accountName, latestStart - now())
                return
            }
            val startedAt = if (attempt == 0) paymentStartedAt else now()
            if (!performAttempt(paymentId, amount, startedAt, latestStart, attempt > 0)) return
        }
    }

    private suspend fun performAttempt(
        paymentId: UUID, amount: Int, startedAt: Long, latestStart: Long, isRetry: Boolean,
    ): Boolean {
        val transactionId = UUID.randomUUID()
        val submittedAt = now()

        // Persist the attempt before contacting the provider so its outcome can be recorded against it.
        withContext(Dispatchers.IO) {
            paymentESService.update(paymentId) {
                it.logSubmission(
                    submittedAt < latestStart,
                    transactionId,
                    submittedAt,
                    Duration.ofMillis(submittedAt - startedAt)
                )
            }
        }

        val transmission = Transmission()
        val response = try {
            callProvider(paymentId, transactionId, amount, latestStart, isRetry, transmission)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            val timedOut = isPaymentRequestTimeout(e)
            val reason = when (e) {
                is InterruptedException -> "Payment submission interrupted."
                else -> when {
                    timedOut && transmission.headersStarted -> "Request timeout; payment result unknown."
                    timedOut -> "Request timeout before sending headers."
                    else -> "Payment HTTP error: ${e.javaClass.simpleName}."
                }
            }
            logger.warn("[{}] Payment call failed: payment={}, txId={}, reason={}", accountName, paymentId, transactionId, reason)
            withContext(Dispatchers.IO) {
                paymentESService.update(paymentId) {
                    it.logProcessing(false, now(), transactionId, reason = reason)
                }
            }
            return timedOut && !transmission.headersStarted
        }

        val body = response?.body
        val success = body?.result == true
        val reason = if (body == null) "deadline_exceeded" else body.message
        if (success) {
            logger.info("[{}] Payment succeeded: payment={}, txId={}", accountName, paymentId, transactionId)
        } else {
            logger.warn("[{}] Payment failed: payment={}, txId={}, status={}, isTimeout={}, reason={}",
                accountName, paymentId, transactionId, response?.status, response?.isTimeout, reason)
        }
        withContext(Dispatchers.IO) {
            paymentESService.update(paymentId) {
                it.logProcessing(success, now(), transactionId, reason = reason)
            }
        }
        if (response?.isTimeout == true) return true
        return !success && reason == "Temporary error"
    }

    private suspend fun callProvider(
        paymentId: UUID, transactionId: UUID, amount: Int, latestStart: Long,
        isRetry: Boolean, transmission: Transmission,
    ): PaymentProviderResponse? {
        val remainingMillis = latestStart - now()
        if (remainingMillis <= 0) {
            logger.warn("[{}] DROP no_budget payment={} txId={} remaining={}ms", accountName, paymentId, transactionId, remainingMillis)
            return null
        }
        //  || !concurrentRequests.tryAcquire(remainingMillis, TimeUnit.MILLISECONDS)
        val acquired = withTimeoutOrNull(remainingMillis) {
            concurrentRequests.acquire()
            true
        } ?: run {
            logger.warn("[{}] DROP sem_timeout payment={} txId={} waited={}ms permits={}",
                accountName, paymentId, transactionId, remainingMillis, concurrentRequests.availablePermits)
            return null
        }

        try {
            val url = "http://$paymentProviderHostPort/external/process".toHttpUrl().newBuilder()
                .addQueryParameter("serviceName", serviceName)
                .addQueryParameter("token", token)
                .addQueryParameter("accountName", accountName)
                .addQueryParameter("transactionId", transactionId.toString())
                .addQueryParameter("paymentId", paymentId.toString())
                .addQueryParameter("amount", amount.toString())
                .addQueryParameter("timeout", timeoutPolicy.providerTimeout)
            val request = Request.Builder().url(url.build()).post(emptyBody)
                .tag(Transmission::class.java, transmission).build()
            val call = client.newCall(request)
            if (!requestRateLimiter.tryTickBefore(latestStart)) {
                logger.warn("[{}] DROP rate_limit payment={} txId={}", accountName, paymentId, transactionId)
                return null
            }
            if (now() >= latestStart) {
                logger.warn("[{}] DROP deadline_after_rate payment={} txId={}", accountName, paymentId, transactionId)
                return null
            }

            call.timeout().timeout(timeoutPolicy.callMillis, TimeUnit.MILLISECONDS)
            logger.debug("[{}] Sending payment: payment={}, txId={}", accountName, paymentId, transactionId)
            return accountMetrics.observeRequest(isRetry) {
                requestMetrics.paymentOutgoing.increment()
                try {
                    executeAsync(call, paymentId, transactionId)
                } finally {
                    requestMetrics.served.increment()
                }
//                call.execute().use { response ->
//                    try {
//                        executeAsync(call, paymentId, transactionId)
////                        val body = mapper.readValue(response.body?.string(), ExternalSysResponse::class.java)
////                        check(body.paymentId == paymentId.toString() && body.transactionId == transactionId.toString()) {
////                            "Unmatched payment response"
////                        }
////                        check(response.isSuccessful || !body.result) { "Inconsistent payment response" }
////                        PaymentProviderResponse(body, response.code)
//                    } finally {
//                        requestMetrics.served.increment()
//                    }
//                }
            }
        } finally {
            concurrentRequests.release()
        }
    }

    private suspend fun executeAsync(
        call: Call, paymentId: UUID, transactionId: UUID,
    ): PaymentProviderResponse = suspendCancellableCoroutine { cont ->
        cont.invokeOnCancellation { call.cancel() }
        call.enqueue(object : Callback {
            override fun onFailure(c: Call, e: java.io.IOException) {
                if (cont.isCancelled) {
                    logger.warn("[{}] CALL cancelled payment={} txId={}", accountName, paymentId, transactionId)
                    return
                }
                logger.warn("[{}] CALL failed payment={} txId={} err={}", accountName, paymentId, transactionId, e.toString())
                val mapped = when {
                    e is InterruptedIOException && e.message == "Canceled" -> SocketTimeoutException("timeout")
                    else -> e
                }
                cont.resumeWithException(mapped)
            }

            override fun onResponse(c: Call, response: Response) {
                response.use { r ->
                    if (cont.isCancelled) return
                    try {
                        logger.debug("[{}] RESP status={} payment={} txId={}", accountName, r.code, paymentId, transactionId)
                        val body = mapper.readValue(r.body?.string(), ExternalSysResponse::class.java)
                        check(body.paymentId == paymentId.toString() && body.transactionId == transactionId.toString()) {
                            "Unmatched payment response"
                        }
                        check(r.isSuccessful || !body.result) { "Inconsistent payment response" }
                        cont.resume(PaymentProviderResponse(body, r.code))
                    } catch (t: Throwable) {
                        cont.resumeWithException(t as? Exception ?: RuntimeException(t))
                    }
                }
            }
        })
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

}

public fun now() = System.currentTimeMillis()
