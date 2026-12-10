package ru.quipy.payments.logic

import org.springframework.stereotype.Component
import org.springframework.jdbc.core.ConnectionCallback
import org.springframework.jdbc.core.JdbcTemplate
import ru.quipy.core.EventSourcingProperties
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
internal class PaymentBatchJournal(
    private val store: EventStore,
    private val mapper: EventMapper,
    private val jdbc: JdbcTemplate,
    properties: EventSourcingProperties,
) {
    private val schema = properties.dbSchema.replace("\"", "\"\"")
    private val insert = """
        INSERT INTO "$schema".event_record
            (id, aggregate_table_name, aggregate_id, aggregate_version, event_title, payload, saga_context)
        SELECT payment_id || '-' || CAST(? AS text), ?, payment_id, ?, ?, payload, 'null'
        FROM unnest(?::text[], ?::text[]) AS batch(payment_id, payload)
        ON CONFLICT (id) DO NOTHING
    """.trimIndent()

    // Each fresh aggregate has one owner and one provider attempt in the bulk protocol.
    // Keep the same record IDs, versions and payloads used by the single-payment writer.
    fun create(batch: List<BatchPayment>) {
        append(batch.map { p ->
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

    // Each call appends the same stage for independent payments in one atomic statement.
    fun append(records: List<EventRecord>) {
        val stage = records.first()
        val added = jdbc.execute(ConnectionCallback { connection ->
            connection.prepareStatement(insert).use { statement ->
                val ids = connection.createArrayOf("text", records.map { it.aggregateId.toString() }.toTypedArray())
                val payloads = connection.createArrayOf("text", records.map { it.payload }.toTypedArray())
                try {
                    statement.setLong(1, stage.aggregateVersion)
                    statement.setString(2, PAYMENT_TABLE)
                    statement.setLong(3, stage.aggregateVersion)
                    statement.setString(4, stage.eventTitle)
                    statement.setArray(5, ids)
                    statement.setArray(6, payloads)
                    statement.executeUpdate()
                } finally {
                    ids.free()
                    payloads.free()
                }
            }
        })
        if (added != records.size) {
            // A retry after an ambiguous commit is safe only for the original payload.
            check(records.all { record ->
                store.findEventRecordsWithAggregateVersionGraterThan(PAYMENT_TABLE, record.aggregateId, record.aggregateVersion - 1)
                    .any { it.id == record.id && it.payload == record.payload }
            }) { "Conflicting payment journal records" }
        }
    }

    private fun record(payment: BatchPayment, version: Long, event: Event<PaymentAggregate>): EventRecord {
        event.version = version
        return EventRecord("${payment.paymentId}-$version", payment.paymentId, version, event.name,
            mapper.eventToString(event), event.sagaContext)
    }
}
