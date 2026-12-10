package ru.quipy.payments.logic

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.sun.net.httpserver.HttpServer
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.mockito.Mockito.*
import ru.quipy.apigateway.APIController.Order
import ru.quipy.apigateway.APIController.OrderStatus
import ru.quipy.payments.logic.PaymentMetrics.Outcome
import java.net.InetSocketAddress
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class BulkPaymentTest {
    private val mapper = jacksonObjectMapper()
    private val registry = SimpleMeterRegistry()
    private val metrics = PaymentMetrics(registry, "shop")
    private val account = PaymentAccountProperties("shop", "acc-12", 20_000, 1100, 30, Duration.ofSeconds(10), true)

    @Test
    fun `one PUT carries each live payment and matches shuffled partial results by both IDs`() {
        val requests = AtomicInteger()
        val received = CompletableFuture<Pair<String, String>>()
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/external/process/bulk") { exchange ->
            requests.incrementAndGet()
            val body = exchange.requestBody.bufferedReader().use { it.readText() }
            received.complete(exchange.requestMethod to body)
            val items = mapper.readTree(body)["requests"]
            val replies = listOf(2, 1, 0).map { i ->
                mapOf("transactionId" to items[i]["transactionId"].asText(),
                    "paymentId" to items[if (i == 2) 1 else i]["paymentId"].asText(),
                    "result" to (i != 1), "message" to if (i == 1) "Declined" else null)
            }
            val response = mapper.writeValueAsBytes(mapOf("responses" to replies))
            exchange.sendResponseHeaders(200, response.size.toLong())
            exchange.responseBody.use { it.write(response) }
        }
        server.start()
        try {
            val batch = List(5) { i ->
                BatchPayment(UUID.randomUUID(), UUID.randomUUID(), 100 + i, if (i == 4) 0 else now() + 10_000)
            }
            val provider = BulkPaymentProvider(account, mapper, "127.0.0.1:${server.address.port}", "token", 5000, metrics)
            val results = provider.send(batch)
            val (method, body) = received.get(5, TimeUnit.SECONDS)
            assertEquals("PUT", method)
            val sent = mapper.readTree(body)
            assertEquals("acc-12", sent["accountName"].asText())
            assertEquals("shop", sent["serviceName"].asText())
            assertEquals(batch.take(4).map { it.paymentId.toString() }, sent["requests"].map { it["paymentId"].asText() })
            assertEquals(listOf(100, 101, 102, 103), sent["requests"].map { it["amount"].asInt() })
            assertEquals(listOf(Outcome.SUCCESS, Outcome.PROVIDER_REJECTED, Outcome.PROVIDER_REJECTED,
                Outcome.PROVIDER_REJECTED, Outcome.DEADLINE), batch.map { results.getValue(it).outcome })
            assertEquals("Declined", results.getValue(batch[1]).reason)
            assertEquals(1, requests.get())
        } finally {
            server.stop(0)
        }
    }

    @Test
    fun `a slow provider does not delay acknowledgment of the next durable payment`() {
        val started = CountDownLatch(1)
        val release = CountDownLatch(1)
        val provider = mock(BulkPaymentProvider::class.java)
        doAnswer { call ->
            val batch = call.getArgument<List<BatchPayment>>(0)
            started.countDown()
            check(release.await(10, TimeUnit.SECONDS))
            batch.associateWith { PaymentResult(Outcome.SUCCESS) }
        }.`when`(provider).send(anyList())
        val journal = mock(PaymentBatchJournal::class.java)
        val intake = BulkPaymentIntake(provider, journal, metrics, registry, account, 1, 1, 1, 10)
        val order = Order(UUID.randomUUID(), UUID.randomUUID(), now(), OrderStatus.COLLECTING, 100)
        intake.start()
        try {
            requireNotNull(intake.submit(order, UUID.randomUUID(), now() + 10_000)).get(3, TimeUnit.SECONDS)
            assertTrue(started.await(3, TimeUnit.SECONDS))
            requireNotNull(intake.submit(order, UUID.randomUUID(), now() + 10_000)).get(3, TimeUnit.SECONDS)
            assertNull(intake.submit(order, UUID.randomUUID(), now() + 10_000))
            verify(journal, times(2)).create(anyList())
        } finally {
            release.countDown()
            intake.shutdown()
        }
    }

    @Test
    fun `full intake and failed storage do not acknowledge a payment or contact the provider`() {
        val provider = mock(BulkPaymentProvider::class.java)
        val journal = mock(PaymentBatchJournal::class.java)
        doThrow(IllegalStateException("storage unavailable")).`when`(journal).create(anyList())
        val intake = BulkPaymentIntake(provider, journal, metrics, registry, account, 1, 1, 2, 10)
        val order = Order(UUID.randomUUID(), UUID.randomUUID(), now(), OrderStatus.COLLECTING, 100)
        val accepted = requireNotNull(intake.submit(order, UUID.randomUUID(), now() + 5000))
        assertFalse(accepted.isDone)
        assertNull(intake.submit(order, UUID.randomUUID(), now() + 5000))
        intake.start()
        try {
            assertThrows(ExecutionException::class.java) { accepted.get(5, TimeUnit.SECONDS) }
            verifyNoInteractions(provider)
        } finally {
            intake.shutdown()
        }
    }
}
