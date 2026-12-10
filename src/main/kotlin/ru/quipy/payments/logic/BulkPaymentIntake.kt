package ru.quipy.payments.logic

import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import jakarta.annotation.PostConstruct
import jakarta.annotation.PreDestroy
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.dao.DataAccessResourceFailureException
import org.springframework.dao.RecoverableDataAccessException
import org.springframework.dao.TransientDataAccessException
import org.springframework.stereotype.Service
import org.springframework.transaction.CannotCreateTransactionException
import ru.quipy.apigateway.APIController.Order
import ru.quipy.common.utils.NamedThreadFactory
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
    // One permit per payment, across the input queue and batches waiting for a worker.
    private val pending = Semaphore(capacity)
    private val writers = Executors.newFixedThreadPool(minOf(4, workers), NamedThreadFactory("payment-intake-db"))
    private val workersPool = ThreadPoolExecutor(concurrency, concurrency, 0, TimeUnit.MILLISECONDS,
        LinkedBlockingQueue(capacity), NamedThreadFactory("payment-bulk"))
    private val collector = NamedThreadFactory("payment-batch-collector").newThread(::collect)
    @Volatile private var accepting = true

    init {
        Gauge.builder("payment.queue.size", pending) { (capacity - it.availablePermits()).toDouble() }.tag("service", metrics.serviceName).register(registry)
        Gauge.builder("payment.queue.capacity", queue) { capacity.toDouble() }.tag("service", metrics.serviceName).register(registry)
        Gauge.builder("payment.active.workers", workersPool) { it.activeCount.toDouble() }
            .tag("service", metrics.serviceName).register(registry)
    }

    @PostConstruct
    fun start() = collector.start()

    @Synchronized
    override fun submit(order: Order, paymentId: UUID, deadline: Long): CompletableFuture<Long>? {
        val payment = BatchPayment(order.id, paymentId, order.price, deadline)
        val accepted = accepting && deadline > payment.createdAt && pending.tryAcquire()
        metrics.incomingDecision(accepted)
        if (!accepted) return null
        queue.add(payment)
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
            writers.execute { acknowledge(batch) }
        }
    }

    private fun acknowledge(batch: List<BatchPayment>) {
        try {
            journal.create(batch)
        } catch (e: Exception) {
            pending.release(batch.size)
            batch.forEach { it.accepted.completeExceptionally(e) }
            logger.error("Could not persist incoming payments", e)
            return
        }
        batch.forEach { it.accepted.complete(it.createdAt) }
        workersPool.execute {
            pending.release(batch.size)
            try {
                process(batch)
            } catch (e: Exception) {
                logger.error("Could not process payment batch", e)
            }
        }
    }

    private fun process(batch: List<BatchPayment>) {
        val at = now()
        persist(journal.submissionRecords(batch, at))
        val results = try {
            provider.send(batch)
        } catch (e: Exception) {
            logger.error("Payment provider call failed", e)
            batch.associateWith { PaymentResult(Outcome.INTERNAL_ERROR, e.javaClass.simpleName) }
        }
        persist(journal.resultRecords(results, at, now()))
        results.values.forEach { metrics.completed(it.outcome) }
    }

    // A lost database acknowledgement can be retried with these exact records.
    // The provider call must never be repeated to repair a journal write.
    private fun persist(records: List<EventRecord>) {
        while (true) {
            try {
                journal.append(records)
                return
            } catch (e: Exception) {
                if (e !is TransientDataAccessException && e !is RecoverableDataAccessException &&
                    e !is DataAccessResourceFailureException && e !is CannotCreateTransactionException) throw e
                logger.warn("Retrying journal write for {} payments", records.size, e)
                Thread.sleep(1000)
            }
        }
    }

    @PreDestroy
    fun shutdown() {
        synchronized(this) { accepting = false }
        collector.join()
        writers.shutdown()
        writers.awaitTermination(60, TimeUnit.SECONDS)
        workersPool.shutdown()
        workersPool.awaitTermination(65, TimeUnit.SECONDS)
    }
}
