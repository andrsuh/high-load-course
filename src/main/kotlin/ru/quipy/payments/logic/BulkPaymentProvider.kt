package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.stereotype.Component
import ru.quipy.payments.logic.PaymentMetrics.Outcome
import java.io.IOException
import java.io.InterruptedIOException
import java.time.Duration
import java.util.UUID
import java.util.concurrent.TimeUnit

@Component
@ConditionalOnProperty(name = ["payment.accounts"], havingValue = "acc-12")
internal class BulkPaymentProvider(
    private val account: PaymentAccountProperties,
    private val mapper: ObjectMapper,
    @param:Value("\${payment.hostPort}") hostPort: String,
    @param:Value("\${payment.token}") token: String,
    @param:Value("\${payment.provider-call-timeout-millis:60000}") private val timeoutMillis: Long,
    private val metrics: PaymentMetrics,
) {
    private val endpoint = "http://$hostPort/external/process/bulk".toHttpUrl().newBuilder()
        .addQueryParameter("token", token).build()
    private val client = OkHttpClient.Builder().retryOnConnectionFailure(false)
        .followRedirects(false).followSslRedirects(false).readTimeout(0, TimeUnit.MILLISECONDS).build()
    private val admission = AccountAdmission(account.rateLimitPerSec, account.parallelRequests)

    fun send(batch: List<BatchPayment>): Map<BatchPayment, PaymentResult> {
        val latestDeadline = batch.maxOf { it.deadline }
        if (!admission.acquireRatePermit(latestDeadline, Duration.ZERO)) {
            return batch.associateWith { expired }
        }
        admission.releaseRatePermit()
        val (live, late) = batch.partition { it.deadline > now() }
        if (live.isEmpty()) return late.associateWith { expired }

        val body = BulkRequest(account.serviceName, account.accountName,
            live.map { Item(it.transactionId, it.paymentId, it.amount) })
        val request = Request.Builder().url(endpoint).put(
            mapper.writeValueAsBytes(body).toRequestBody("application/json".toMediaType())
        ).build()
        val call = client.newCall(request)
        call.timeout().timeout(minOf(timeoutMillis, (latestDeadline - now()).coerceAtLeast(1)), TimeUnit.MILLISECONDS)
        val started = System.nanoTime()
        live.forEach { metrics.providerStarted(account.accountName) }
        val results = try {
            call.execute().use { response ->
                if (response.isSuccessful) {
                    val replies = mapper.readValue(requireNotNull(response.body).byteStream(), BulkResponse::class.java)
                    match(live, replies.responses, now())
                } else {
                    live.associateWith { PaymentResult(Outcome.HTTP_ERROR, "Provider HTTP ${response.code}") }
                }
            }
        } catch (e: IOException) {
            val outcome = if (e is InterruptedIOException) Outcome.TIMEOUT else Outcome.IO_ERROR
            live.associateWith { PaymentResult(outcome, e.javaClass.simpleName) }
        }
        val duration = System.nanoTime() - started
        results.values.forEach { metrics.providerFinished(account.accountName, it.outcome, duration) }
        return results + late.associateWith { expired }
    }

    private fun match(batch: List<BatchPayment>, replies: List<ExternalSysResponse>, at: Long): Map<BatchPayment, PaymentResult> {
        val byTransaction = replies.groupBy { it.transactionId }
        return batch.associateWith { p ->
            val reply = byTransaction[p.transactionId.toString()]?.singleOrNull()
            when {
                reply == null || reply.paymentId != p.paymentId.toString() ->
                    PaymentResult(Outcome.PROVIDER_REJECTED, "Missing or mismatched provider result")
                reply.result -> PaymentResult(if (at < p.deadline) Outcome.SUCCESS else Outcome.LATE_SUCCESS)
                else -> PaymentResult(when (reply.message) {
                    "parallel_requests_limit_breached" -> Outcome.PARALLEL_LIMIT
                    "rate_limit_breached" -> Outcome.RATE_LIMIT
                    "Temporary error" -> Outcome.TEMPORARY_ERROR
                    else -> Outcome.PROVIDER_REJECTED
                }, reply.message)
            }
        }
    }

    private data class Item(val transactionId: UUID, val paymentId: UUID, val amount: Int)
    private data class BulkRequest(val serviceName: String, val accountName: String, val requests: List<Item>)
    private data class BulkResponse(val responses: List<ExternalSysResponse>)
    private val expired = PaymentResult(Outcome.DEADLINE, "Payment deadline expired before dispatch")
}
