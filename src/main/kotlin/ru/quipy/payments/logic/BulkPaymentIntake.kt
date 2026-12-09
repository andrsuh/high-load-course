package ru.quipy.payments.logic

import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import jakarta.annotation.PostConstruct
import jakarta.annotation.PreDestroy
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.dao.DataAccessException
import org.springframework.http.HttpStatus
import org.springframework.stereotype.Service
import org.springframework.transaction.CannotCreateTransactionException
import org.springframework.web.server.ResponseStatusException
import ru.quipy.apigateway.APIController.Order
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.exceptions.DuplicateEventIdException
import ru.quipy.domain.EventRecord
import ru.quipy.payments.logic.PaymentMetrics.Outcome
import java.util.UUID
import java.util.concurrent.*

@Service
@ConditionalOnProperty(name = ["payment.accounts"], havingValue = "acc-12")
internal class BulkPaymentIntake(
    private val provider: BulkPaymentProvider,
    private val journal: PaymentBatchJournal,
    private val metrics: PaymentMetrics,
    registry: MeterRegistry,
    account: PaymentAccountProperties,
    @param:Value("\${payment.executor.workers:128}") workers: Int,
    @param:Value("\${payment.bulk.queue-capacity:8192}") capacity: Int,
    @param:Value("\${payment.bulk.batch-size:128}") maxBatchSize: Int,
    @param:Value("\${payment.bulk.max-wait-millis:100}") private val maxWaitMillis: Long,
) : PaymentIntake {
    init {
        require(workers > 0 && capacity > 0 && maxBatchSize > 0 && maxWaitMillis > 0 && account.parallelRequests > 0)
    }

    private val logger = LoggerFactory.getLogger(javaClass)
    private val queue = ArrayBlockingQueue<BatchPayment>(capacity)
    private val batchSize = minOf(maxBatchSize, account.parallelRequests)
    private val concurrency = minOf(workers, account.parallelRequests / batchSize)
    private val slots = Semaphore(concurrency)
    private val workersPool = Executors.newFixedThreadPool(concurrency, NamedThreadFactory("payment-bulk"))
    private val collector = NamedThreadFactory("payment-batch-collector").newThread(::collect)
    @Volatile private var accepting = true

    init {
        Gauge.builder("payment.queue.size", queue) { it.size.toDouble() }.tag("service", metrics.serviceName).register(registry)
        Gauge.builder("payment.queue.capacity", queue) { capacity.toDouble() }.tag("service", metrics.serviceName).register(registry)
        Gauge.builder("payment.active.workers", slots) { (concurrency - it.availablePermits()).toDouble() }
            .tag("service", metrics.serviceName).register(registry)
    }

    @PostConstruct
    fun start() = collector.start()

    @Synchronized
    override fun submit(order: Order, paymentId: UUID, deadline: Long): CompletableFuture<Long>? {
        val payment = BatchPayment(order.id, paymentId, order.price, deadline)
        val accepted = accepting && deadline > payment.createdAt && queue.offer(payment)
        metrics.incomingDecision(accepted)
        if (!accepted) return null
        metrics.received()
        return payment.accepted
    }

    private fun collect() {
        while (accepting || queue.isNotEmpty()) {
            val first = queue.poll(maxWaitMillis, TimeUnit.MILLISECONDS) ?: continue
            val batch = ArrayList<BatchPayment>(batchSize)
            batch.add(first)
            val end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(maxWaitMillis)
            while (batch.size < batchSize) {
                queue.drainTo(batch, batchSize - batch.size)
                if (batch.size == batchSize || !accepting) break
                batch.add(queue.poll(end - System.nanoTime(), TimeUnit.NANOSECONDS) ?: break)
            }
            slots.acquire()
            workersPool.execute {
                try {
                    process(batch)
                } catch (e: Exception) {
                    batch.forEach { it.accepted.completeExceptionally(e) }
                    logger.error("Could not process payment batch", e)
                } finally {
                    slots.release()
                }
            }
        }
    }

    private fun process(batch: List<BatchPayment>) {
        val at = now()
        val (live, expired) = batch.partition { it.deadline > at }
        expired.forEach {
            it.accepted.completeExceptionally(ResponseStatusException(HttpStatus.REQUEST_TIMEOUT, "Payment deadline expired"))
            metrics.completed(Outcome.DEADLINE)
        }
        if (live.isEmpty()) return

        journal.submit(live, at)
        live.forEach { it.accepted.complete(it.createdAt) }
        val results = try {
            provider.send(live)
        } catch (e: Exception) {
            logger.error("Payment provider call failed", e)
            live.associateWith { PaymentResult(Outcome.INTERNAL_ERROR, e.javaClass.simpleName) }
        }
        storeResults(journal.resultRecords(results, at, now()))
        results.values.forEach { metrics.completed(it.outcome) }
    }

    // A lost database acknowledgement can be retried with these exact records.
    // The provider call must never be repeated to repair a journal write.
    private fun storeResults(records: List<EventRecord>) {
        while (true) {
            try {
                try {
                    journal.finish(records)
                } catch (e: DuplicateEventIdException) {
                    if (!journal.alreadyStored(records)) throw e
                }
                return
            } catch (e: Exception) {
                if (e !is DataAccessException && e !is CannotCreateTransactionException) throw e
                logger.warn("Retrying payment result storage for {} payments", records.size, e)
                Thread.sleep(1000)
            }
        }
    }

    @PreDestroy
    fun shutdown() {
        synchronized(this) { accepting = false }
        collector.join()
        workersPool.shutdown()
        workersPool.awaitTermination(65, TimeUnit.SECONDS)
    }
}
