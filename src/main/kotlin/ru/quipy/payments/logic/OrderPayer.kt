package ru.quipy.payments.logic

import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.api.PaymentOutcome
import java.time.Duration
import java.util.UUID
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.SynchronousQueue
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

@Service
class OrderPayer(
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentService: PaymentService,
    private val metrics: PaymentExecutorMetrics,
    @Value("\${payment.executor.threads}") threads: Int,
    @Value("\${payment.executor.max-threads}") maxThreads: Int,
) {
    private val logger = LoggerFactory.getLogger(OrderPayer::class.java)
    private val inFlight = AtomicInteger()
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val paymentExecutor = ThreadPoolExecutor(
        threads,
        maxThreads,
        60L,
        TimeUnit.SECONDS,
        SynchronousQueue(),
        NamedThreadFactory("payment-submission-executor"),
        ThreadPoolExecutor.AbortPolicy(),
    )

    init {
        metrics.bindTo(paymentExecutor, inFlight)
    }

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        val createdAt = now()
        val account = paymentService.selectAccount() ?: reject("no_account")
        val capacity = account.admissionCapacity(deadline, createdAt)
        if (capacity == 0) reject("deadline")
        reserve(capacity)
        if (!account.tryAdmit()) {
            inFlight.decrementAndGet()
            reject("rate")
        }
        try {
            paymentExecutor.execute {
                val transactionId = UUID.randomUUID()
                try {
                    paymentESService.create { it.create(paymentId, orderId, amount, transactionId) }
                } catch (e: Exception) {
                    inFlight.decrementAndGet()
                    metrics.finished("creation_write_error")
                    logger.error("Failed to persist accepted payment {}", paymentId, e)
                    return@execute
                }
                scope.launch(start = CoroutineStart.UNDISPATCHED) {
                    processAcceptedPayment(account, paymentId, transactionId, amount, createdAt, deadline)
                }
            }
        } catch (e: RejectedExecutionException) {
            inFlight.decrementAndGet()
            metrics.rejected("executor")
            throw e
        }
        return createdAt
    }

    private fun reserve(capacity: Int) {
        while (true) {
            val current = inFlight.get()
            if (current >= capacity) reject("capacity")
            if (inFlight.compareAndSet(current, current + 1)) return
        }
    }

    private suspend fun processAcceptedPayment(
        account: PaymentExternalSystemAdapter,
        paymentId: UUID,
        transactionId: UUID,
        amount: Int,
        createdAt: Long,
        deadline: Long,
    ) {
        try {
            val result = try {
                account.performPayment(paymentId, transactionId, amount, deadline)
            } catch (e: CancellationException) {
                PaymentResult(PaymentOutcome.UNKNOWN, transactionId, "processing_cancelled")
            } catch (e: Exception) {
                logger.error("Unexpected payment processing failure, payment={}", paymentId, e)
                PaymentResult(PaymentOutcome.UNKNOWN, transactionId, "processing_error")
            }
            withContext(NonCancellable + Dispatchers.IO) {
                try {
                    paymentESService.update(paymentId) {
                        it.logProcessing(
                            result.outcome, now(), result.transactionId, result.reason,
                            sentAt = result.sentAt,
                            timeBeforeSend = result.sentAt?.let { time ->
                                Duration.ofMillis((time - createdAt).coerceAtLeast(0))
                            },
                        )
                    }
                    metrics.finished(result.reason)
                } catch (e: Exception) {
                    metrics.finished("result_write_error")
                    logger.error("Failed to persist payment result, payment={}, outcome={}", paymentId, result.outcome, e)
                }
            }
        } finally {
            inFlight.decrementAndGet()
        }
    }

    private fun reject(reason: String): Nothing {
        metrics.rejected(reason)
        throw RejectedExecutionException(reason)
    }

    @PreDestroy
    fun stop() {
        paymentExecutor.shutdown()
        scope.cancel()
    }
}
