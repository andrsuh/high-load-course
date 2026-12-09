package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import kotlinx.coroutines.selects.onTimeout
import kotlinx.coroutines.selects.select
import ru.quipy.common.utils.RequestMetrics
import java.io.IOException
import java.net.URI
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.UUID

internal class PaymentBulkDispatcher(
    private val account: PaymentAccountProperties,
    private val endpoint: String,
    private val timeoutPolicy: PaymentTimeoutPolicy,
    private val mapper: ObjectMapper,
    private val requestMetrics: RequestMetrics,
    registry: MeterRegistry,
    concurrencyLimit: Int,
    private val execute: suspend (HttpRequest, Duration) -> HttpResponse<String>,
) : AutoCloseable {
    private companion object {
        const val MAX_BATCH_SIZE = 8
        const val MAX_WAIT_MS = 8L
        const val MAX_DEADLINE_SPREAD_MS = 50L
    }

    data class Payment(val transactionId: UUID, val paymentId: UUID, val amount: Int)

    data class Reply(
        val sentAt: Long,
        val startedAtNanos: Long,
        val response: Result<PaymentProviderResponse>,
    )

    private data class Pending(val payment: Payment, val deadline: Long, val queuedAt: Long = now()) {
        val reply = CompletableDeferred<Reply?>()
    }

    private data class BatchRequest(val serviceName: String, val accountName: String, val requests: List<Payment>)
    private data class BatchResponse(val responses: List<ExternalSysResponse>)

    private val maxBatchSize = minOf(MAX_BATCH_SIZE, concurrencyLimit, account.rateLimitPerSec)
    private val queue = Channel<Pending>(concurrencyLimit, onUndeliveredElement = { it.reply.cancel() })
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val sizes = registry.summary(
        "payments.provider.batch.size", "service", account.serviceName, "accountName", account.accountName,
    )

    init {
        scope.launch { collect() }
    }

    suspend fun submit(payment: Payment, deadline: Long): Reply? {
        val pending = Pending(payment, deadline)
        try {
            queue.send(pending)
            return pending.reply.await()
        } finally {
            pending.reply.cancel()
        }
    }

    @OptIn(ExperimentalCoroutinesApi::class)
    private suspend fun CoroutineScope.collect() {
        var next: Pending? = null
        try {
            while (true) {
                val first = next ?: queue.receiveCatching().getOrNull() ?: return
                next = null
                if (!first.reply.isActive || first.deadline <= now()) {
                    first.reply.complete(null)
                    continue
                }

                val batch = mutableListOf(first)
                var earliest = first.deadline
                var latest = first.deadline
                val flushAt = first.queuedAt + MAX_WAIT_MS
                try {
                    while (batch.size < maxBatchSize) {
                        val remaining = minOf(earliest, flushAt) - now()
                        if (remaining <= 0) break
                        val candidate = select<Pending?> {
                            queue.onReceiveCatching { it.getOrNull() }
                            onTimeout(remaining) { null }
                        } ?: break
                        if (!candidate.reply.isActive || candidate.deadline <= now()) {
                            candidate.reply.complete(null)
                            continue
                        }
                        val newEarliest = minOf(earliest, candidate.deadline)
                        val newLatest = maxOf(latest, candidate.deadline)
                        if (newLatest - newEarliest > MAX_DEADLINE_SPREAD_MS) {
                            next = candidate
                            break
                        }
                        batch += candidate
                        earliest = newEarliest
                        latest = newLatest
                    }
                    launch(start = CoroutineStart.UNDISPATCHED) { dispatch(batch) }
                } catch (e: CancellationException) {
                    batch.forEach { it.reply.cancel(e) }
                    throw e
                }
            }
        } finally {
            next?.reply?.cancel()
        }
    }

    private suspend fun dispatch(batch: List<Pending>) {
        val current = now()
        val active = batch.filter { it.reply.isActive && it.deadline > current }
        for (item in batch) {
            if (item.deadline <= current) item.reply.complete(null)
        }
        if (active.isEmpty()) return

        var sentAt = current
        var startedAtNanos = System.nanoTime()
        try {
            val payload = BatchRequest(account.serviceName, account.accountName, active.map { it.payment })
            val bodyBytes = mapper.writeValueAsBytes(payload)
            sentAt = now()
            val remainingMillis = active.minOf { it.deadline } - sentAt
            if (remainingMillis <= 0) {
                active.forEach { it.reply.complete(null) }
                return
            }
            val timeout = timeoutPolicy.providerTimeout(remainingMillis)
            val request = HttpRequest.newBuilder(URI.create("$endpoint&timeout=$timeout"))
                .timeout(timeout)
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofByteArray(bodyBytes))
                .build()

            startedAtNanos = System.nanoTime()
            requestMetrics.paymentOutgoing.increment(active.size.toDouble())
            sizes.record(active.size.toDouble())
            val raw = execute(request, timeout)
            val byTransaction = mapper.readValue(raw.body(), BatchResponse::class.java).responses.groupBy { it.transactionId }
            for (item in active) {
                val body = byTransaction[item.payment.transactionId.toString()]?.singleOrNull()
                val response = if (body == null || body.paymentId != item.payment.paymentId.toString()) {
                    Result.failure(IOException("Bulk payment response identifiers do not match"))
                } else {
                    Result.success(PaymentProviderResponse(body, raw.statusCode()))
                }
                item.reply.complete(Reply(sentAt, startedAtNanos, response))
            }
        } catch (e: CancellationException) {
            active.forEach { it.reply.cancel(e) }
            throw e
        } catch (e: Exception) {
            val reply = Reply(sentAt, startedAtNanos, Result.failure(e))
            active.forEach { it.reply.complete(reply) }
        }
    }

    override fun close() {
        queue.cancel()
        scope.cancel()
    }
}
