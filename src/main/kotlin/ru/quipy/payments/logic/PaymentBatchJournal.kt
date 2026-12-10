package ru.quipy.payments.logic

import org.springframework.stereotype.Component
import org.springframework.transaction.annotation.Transactional
import ru.quipy.database.EventStore
import ru.quipy.domain.Event
import ru.quipy.domain.EventRecord
import ru.quipy.mapper.EventMapper
import ru.quipy.payments.api.*
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CompletableFuture

internal class BatchPayment(
    val orderId: UUID,
    val paymentId: UUID,
    val amount: Int,
    val deadline: Long,
    val createdAt: Long = now(),
) {
    val transactionId: UUID = UUID.randomUUID()
    val accepted = CompletableFuture<Long>()
}

internal data class PaymentResult(val outcome: PaymentMetrics.Outcome, val reason: String? = null) {
    val success get() = outcome == PaymentMetrics.Outcome.SUCCESS || outcome == PaymentMetrics.Outcome.LATE_SUCCESS
}

@Component
internal class PaymentBatchJournal(private val store: EventStore, private val mapper: EventMapper) {
    // Each fresh aggregate has one owner and one provider attempt in the bulk protocol.
    // Keep the same record IDs, versions and payloads used by the single-payment writer.
    @Transactional
    fun create(batch: List<BatchPayment>) {
        store.insertEventRecords(PAYMENT_TABLE, batch.map { p ->
            record(p, 1, PaymentCreatedEvent(p.paymentId, p.orderId, p.amount, p.createdAt))
        })
    }

    fun submissionRecords(batch: List<BatchPayment>, submittedAt: Long) = batch.map { p ->
        record(p, 2, PaymentSubmittedEvent(p.paymentId, p.deadline > submittedAt, p.orderId, p.transactionId,
            submittedAt, Duration.ofMillis(submittedAt - p.createdAt), submittedAt))
    }

    fun resultRecords(results: Map<BatchPayment, PaymentResult>, submittedAt: Long, finishedAt: Long) =
        results.map { (p, result) ->
            record(p, 3, PaymentProcessedEvent(p.paymentId, result.success, p.orderId, submittedAt,
                finishedAt, p.amount, p.transactionId, result.reason, Duration.ofMillis(submittedAt - p.createdAt), finishedAt))
        }

    @Transactional
    fun append(records: List<EventRecord>) = store.insertEventRecords(PAYMENT_TABLE, records)

    fun alreadyStored(records: List<EventRecord>) = records.all { record ->
        store.findEventRecordsWithAggregateVersionGraterThan(PAYMENT_TABLE, record.aggregateId, record.aggregateVersion - 1)
            .any { it.id == record.id && it.payload == record.payload }
    }

    private fun record(payment: BatchPayment, version: Long, event: Event<PaymentAggregate>): EventRecord {
        event.version = version
        return EventRecord("${payment.paymentId}-$version", payment.paymentId, version, event.name,
            mapper.eventToString(event), event.sagaContext)
    }
}
