package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import org.slf4j.LoggerFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.config.PaymentTimeoutProperties
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.time.Duration
import java.util.*
import java.util.concurrent.CompletionException
import java.util.concurrent.ExecutorService
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    private val meterRegistry: MeterRegistry,
    private val timeouts: PaymentTimeoutProperties,
    private val retryScheduler: ScheduledExecutorService,
    private val callbackExecutor: ExecutorService,
) : PaymentExternalSystemAdapter {

    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val mapper = ObjectMapper().registerKotlinModule()

        val deadlineGraceMs = 200L
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val parallelRequests = properties.parallelRequests

    private val callTimer = Timer.builder("payment.external.call")
        .publishPercentiles(0.5, 0.8, 0.99)
        .tag("account", accountName)
        .register(meterRegistry)

    private val accountTimeout: Duration = timeouts.timeout[accountName]
        ?: properties.averageProcessingTime.multipliedBy(2)

    private val client = HttpClient.newBuilder()
        .connectTimeout(Duration.ofSeconds(1))
        .build()

    private val activeRequests = AtomicInteger(0)
    private val windowLock = Object()
    private val windowQueue = ArrayDeque<() -> Unit>()

    init {
        Gauge.builder("payment.window.active", activeRequests) { it.get().toDouble() }
            .tag("account", accountName)
            .register(meterRegistry)
        Gauge.builder("payment.window.waiting", this) { it.waitingCount().toDouble() }
            .tag("account", accountName)
            .register(meterRegistry)
    }

    override fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        logger.warn("[$accountName] Submitting payment request for payment $paymentId")

        val transactionId = UUID.randomUUID()

        // Вне зависимости от исхода оплаты важно отметить что она была отправлена.
        // Это требуется сделать ВО ВСЕХ СЛУЧАЯХ, поскольку эта информация используется сервисом тестирования.
        paymentESService.update(paymentId) {
            it.logSubmission(success = true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
        }

        logger.info("[$accountName] Submit: $paymentId , txId: $transactionId")

        sendWhenSlotFree(AttemptContext(paymentId, transactionId, amount, deadline))
    }

    private fun sendWhenSlotFree(ctx: AttemptContext) {
        if (ctx.deadline - now() - deadlineGraceMs <= 0) {
            finalize(ctx, success = false, reason = "Deadline exceeded, dropping retry")
            return
        }

        withWindowSlot { send(ctx) }
    }

    private fun send(ctx: AttemptContext) {
        ctx.attempts++
        if (ctx.attempts > 1) {
            meterRegistry.counter("payment.external.retries", "account", accountName, "reason", ctx.lastReason ?: "unknown")
                .increment()
        }

        val remainingMs = ctx.deadline - now() - deadlineGraceMs
        val callTimeoutMs = minOf(accountTimeout.toMillis(), remainingMs).coerceIn(100L, 100_000L)
        val request = HttpRequest.newBuilder()
            .uri(URI("http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=${ctx.transactionId}&paymentId=${ctx.paymentId}&amount=${ctx.amount}"))
            .header("Accept", "application/json")
            .timeout(Duration.ofMillis(callTimeoutMs))
            .POST(HttpRequest.BodyPublishers.noBody())
            .build()

        val attemptStartedAt = now()
        client.sendAsync(request, HttpResponse.BodyHandlers.ofString())
            .whenCompleteAsync({ response, error -> handleResponse(ctx, attemptStartedAt, response, error) }, callbackExecutor)
    }

    private fun handleResponse(ctx: AttemptContext, attemptStartedAt: Long, response: HttpResponse<String>?, error: Throwable?) {
        callTimer.record(Duration.ofMillis(now() - attemptStartedAt))

        val next = releaseSlot()

        if (error != null) {
            val cause = (error as? CompletionException)?.cause ?: error
            logger.error("[$accountName] Payment attempt failed for txId: ${ctx.transactionId}, payment: ${ctx.paymentId}, attempt ${ctx.attempts}/${timeouts.maxAttempts}", cause)
            retry(ctx, if (cause is HttpTimeoutException) "timeout" else "error", cause.message ?: cause.javaClass.simpleName, 0)
        } else {
            onResponse(ctx, response!!)
        }

        next?.invoke()
    }

    private fun onResponse(ctx: AttemptContext, response: HttpResponse<String>) {
        val code = response.statusCode()
        val body: ExternalSysResponse? = try {
            mapper.readValue(response.body(), ExternalSysResponse::class.java)
        } catch (e: Exception) {
            logger.error("[$accountName] [ERROR] Malformed response (HTTP $code) for txId: ${ctx.transactionId}, payment: ${ctx.paymentId}: ${e.message}")
            null
        }

        if (body != null) {
            if (body.result) {
                logger.warn("[$accountName] Payment processed for txId: ${ctx.transactionId}, payment: ${ctx.paymentId}, succeeded: true")
                finalize(ctx, success = true, reason = body.message)
            } else {
                logger.warn("[$accountName] Payment processed for txId: ${ctx.transactionId}, payment: ${ctx.paymentId}, succeeded: false, message: ${body.message}")
                retry(ctx, "business_fail", "External system reported failure: ${body.message}", 0)
            }
            return
        }

        if (code in 200..299) {
            finalize(ctx, success = false, reason = "Malformed response (HTTP $code)")
            return
        }

        if (!isRetryable(code)) {
            logger.error("[$accountName] Non-retryable HTTP $code for txId: ${ctx.transactionId}, payment: ${ctx.paymentId}")
            finalize(ctx, success = false, reason = "HTTP $code")
            return
        }

        logger.warn("[$accountName] HTTP $code for txId: ${ctx.transactionId}, payment: ${ctx.paymentId}, attempt ${ctx.attempts}/${timeouts.maxAttempts}, retrying")
        val retryAfterSec = response.headers().firstValue("Retry-After").orElse(null)?.toLongOrNull() ?: 0L
        retry(ctx, if (code == 429) "http_429" else "http_5xx", "HTTP $code", retryAfterSec)
    }

    private fun retry(ctx: AttemptContext, reason: String, failure: String, retryAfterSec: Long) {
        ctx.lastReason = reason

        if (ctx.attempts >= timeouts.maxAttempts) {
            finalize(ctx, success = false, reason = failure)
            return
        }

        retryScheduler.schedule({ sendWhenSlotFree(ctx) }, backoffMs(ctx.attempts, retryAfterSec, ctx.deadline), TimeUnit.MILLISECONDS)
    }

    private fun finalize(ctx: AttemptContext, success: Boolean, reason: String?) {
        paymentESService.update(ctx.paymentId) {
            it.logProcessing(success, now(), ctx.transactionId, reason = reason)
        }
    }

    private fun withWindowSlot(action: () -> Unit) {
        val admitted = synchronized(windowLock) {
            if (activeRequests.get() >= parallelRequests) {
                windowQueue.addLast(action)
                false
            } else {
                activeRequests.incrementAndGet()
                true
            }
        }
        if (admitted) action()
    }

    private fun releaseSlot(): (() -> Unit)? {
        synchronized(windowLock) {
            val next = windowQueue.pollFirst()
            if (next == null) activeRequests.decrementAndGet()
            return next
        }
    }

    private fun waitingCount(): Int = synchronized(windowLock) { windowQueue.size }

    private fun isRetryable(code: Int) = code == 429 || code >= 500

    private fun backoffMs(attempt: Int, retryAfter: Long, deadline: Long): Long {
        val exp = timeouts.baseDelayMs * (1L shl (attempt - 1))
        val jitter = ThreadLocalRandom.current().nextLong(0, 150)
        val raw = if (retryAfter > 0) retryAfter * 1000 else minOf(maxOf(exp, timeouts.baseDelayMs), timeouts.maxDelayMs) + jitter
        val budget = (deadline - now() - deadlineGraceMs).coerceAtLeast(0L)
        return minOf(raw, budget)
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

    private class AttemptContext(
        val paymentId: UUID,
        val transactionId: UUID,
        val amount: Int,
        val deadline: Long,
    ) {
        var attempts = 0
        var lastReason: String? = null
    }

}

public fun now() = System.currentTimeMillis()