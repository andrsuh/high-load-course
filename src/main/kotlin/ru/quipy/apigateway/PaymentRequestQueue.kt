package ru.quipy.apigateway

import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import ru.quipy.common.utils.TokenBucketRateLimiter
import ru.quipy.payments.logic.PaymentExternalSystemAdapter
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

@Component
class PaymentRequestQueue(
    paymentAccounts: List<PaymentExternalSystemAdapter>,
    @Value("\${payment.queue.max-pending:0}")
    configuredMaxPending: Int,
    @Value("\${payment.queue.deadline-admission-enabled:true}")
    private val deadlineAdmissionEnabled: Boolean,
    @Value("\${payment.queue.deadline-admission-processing-budget-millis:0}")
    configuredAdmissionProcessingBudgetMillis: Long,
    @Value("\${payment.deadline-safety-margin-millis:200}")
    private val deadlineSafetyMarginMillis: Long,
) {
    init {
        require(paymentAccounts.isNotEmpty()) { "At least one payment account is required." }
        require(paymentAccounts.all { it.rateLimitPerSecond() > 0 && it.parallelism() > 0 })
        require(configuredAdmissionProcessingBudgetMillis >= 0 && deadlineSafetyMarginMillis >= 0)
    }

    private val accountRatePerSecond = paymentAccounts.minOf { it.rateLimitPerSecond() }
    private val dispatchRatePerSecond = accountRatePerSecond
    private val workerCount = paymentAccounts.minOf { it.parallelism() }
    private val tokenCapacity = 1 + (dispatchRatePerSecond - 1) / 200
    private val processingBudgetMillis = configuredAdmissionProcessingBudgetMillis.takeIf { it > 0 }
        ?: paymentAccounts.minOf { it.averageProcessingTime().toMillis() }
    private val maxPending = configuredMaxPending.takeIf { it > 0 } ?: DEFAULT_MAX_PENDING

    private val logger = LoggerFactory.getLogger(PaymentRequestQueue::class.java)
    private val pendingStarts = AtomicInteger()
    private val waiting = Channel<PendingPayment>(maxPending)
    private val workerSlots = Semaphore(workerCount)
    private val jobs = SupervisorJob()
    private val scope = CoroutineScope(Dispatchers.Default + jobs + CoroutineExceptionHandler { _, error ->
        logger.error("Payment processing failed", error)
    })
    private val tokenBucket = TokenBucketRateLimiter(
        rate = dispatchRatePerSecond,
        bucketMaxCapacity = tokenCapacity,
        window = 1,
        timeUnit = TimeUnit.SECONDS,
    )

    init {
        logger.info(
            "Payment scheduler: workers={}, accountRateLimitPerSecond={}, dispatchRatePerSecond={}, tokenCapacity={}, maxPending={}, deadlineAdmissionEnabled={}, admissionProcessingBudgetMillis={}",
            workerCount, accountRatePerSecond, dispatchRatePerSecond, tokenCapacity, maxPending,
            deadlineAdmissionEnabled, processingBudgetMillis,
        )
    }

    private val dispatcher = scope.launch { dispatchLoop() }

    fun submit(deadline: Long, action: suspend (Long) -> Unit): Admission {
        val receivedAt = System.currentTimeMillis()

        while (true) {
            val startsAhead = pendingStarts.get()
            if (!canStartBeforeDeadline(receivedAt, deadline, startsAhead)) {
                return rejected(receivedAt, deadline)
            }
            if (pendingStarts.compareAndSet(startsAhead, startsAhead + 1)) break
        }

        if (waiting.trySend(PendingPayment(receivedAt, action)).isFailure) {
            pendingStarts.decrementAndGet()
            return rejected(receivedAt, deadline)
        }
        return Admission.Accepted(receivedAt)
    }

    private fun rejected(receivedAt: Long, deadline: Long): Admission.Rejected {
        logger.info(
            "Payment admission rejected: pendingStarts={}, deadlineInMillis={}",
            pendingStarts.get(), deadline - receivedAt,
        )
        return Admission.Rejected
    }

    private fun canStartBeforeDeadline(receivedAt: Long, deadline: Long, startsAhead: Int): Boolean {
        if (!deadlineAdmissionEnabled) return true
        val queuedStartDelayMillis = tokenBucket.estimateDelayMillis(startsAhead + 1)
        return queuedStartDelayMillis + processingBudgetMillis + deadlineSafetyMarginMillis < deadline - receivedAt
    }

    private suspend fun dispatchLoop() {
        for (payment in waiting) {
            workerSlots.acquire()
            try {
                while (!tokenBucket.tick()) {
                    delay(maxOf(1L, tokenBucket.estimateDelayMillis(1)))
                }
            } catch (e: CancellationException) {
                workerSlots.release()
                throw e
            }
            pendingStarts.decrementAndGet()
            scope.launch {
                try {
                    payment.action(payment.receivedAt)
                } finally {
                    workerSlots.release()
                }
            }
        }
    }

    @PreDestroy
    fun shutdown() {
        waiting.cancel()
        dispatcher.cancel()
        jobs.complete()
    }

    sealed interface Admission {
        data class Accepted(val receivedAt: Long) : Admission
        data object Rejected : Admission
    }

    private data class PendingPayment(
        val receivedAt: Long,
        val action: suspend (Long) -> Unit,
    )

    private companion object {
        const val DEFAULT_MAX_PENDING = 10_000
    }
}
