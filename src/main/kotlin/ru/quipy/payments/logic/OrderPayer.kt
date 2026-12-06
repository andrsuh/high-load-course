package ru.quipy.payments.logic

import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import ru.quipy.common.utils.*
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.util.*
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit

@Service
class OrderPayer(
    executorMetrics: PaymentExecutorMetrics,
    @Value("\${payment.executor.threads}") threads: Int,
    @Value("\${payment.executor.queue-capacity}") queueCapacity: Int,
    @Value("\${payment.average-processing-time-ms:1000}") private val averageProcessingTimeMs: Long,
    @Value("\${payment.rate-limit-per-sec:110}") private val rateLimitPerSec: Int,
) {

    companion object {
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)
    }

    @Autowired
    private lateinit var paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    @Autowired
    private lateinit var paymentService: PaymentService

    private val requestRateLimiter = TokenBucketRateLimiter(
        rate = 1100,
        bucketMaxCapacity = 20000,
        window = 1000,
        timeUnit = TimeUnit.MILLISECONDS,
    )
    // LeakingBucketRateLimiter(11, Duration.ofMillis(1000), 12) // SlidingWindowRateLimiter(12, Duration.ofMillis(1000)) // TokenBucketRateLimiter(11, 11, 1, TimeUnit.SECONDS)
//    private val requestRateLimiter = CompositeRateLimiter(
//        SlidingWindowRateLimiter(15, Duration.ofMillis(1000)),
//        LeakingBucketRateLimiter(11, Duration.ofMillis(1000), 11)) // TokenBucketRateLimiter(11, 12, 1, TimeUnit.SECONDS) // FixedWindowRateLimiter(11, 1, TimeUnit.SECONDS) // LeakingBucketRateLimiter(11, Duration.ofMillis(1000), 11)
        // TokenBucketRateLimiter(11, 19, 1, TimeUnit.SECONDS) // LeakingBucketRateLimiter(11, Duration.ofMillis(1000), 11)
// SlidingWindowRateLimiter(11, Duration.ofMillis(1000))
    private val paymentExecutor = ThreadPoolExecutor(
        threads,
        threads,
        0L,
        TimeUnit.MILLISECONDS,
        ArrayBlockingQueue(queueCapacity),
        NamedThreadFactory("payment-submission-executor"),
        ThreadPoolExecutor.AbortPolicy()
    )

    init {
        executorMetrics.bindTo(paymentExecutor)
    }

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        val createdAt = System.currentTimeMillis()
        if (!requestRateLimiter.tick()) {
            logger.info("!!! incoming rate limiter")
            throw RejectedExecutionException()
        }

        paymentExecutor.submit {
            val createdEvent = paymentESService.create {
                it.create(
                    paymentId,
                    orderId,
                    amount
                )
            }
            logger.trace("Payment ${createdEvent.paymentId} for order $orderId created.")

            paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
        }
        return createdAt
    }
}
