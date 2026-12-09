package ru.quipy.payments.logic

import ru.quipy.payments.api.PaymentOutcome
import java.time.Duration
import java.util.UUID

interface PaymentService {
    fun selectAccount(): PaymentExternalSystemAdapter?
}

/** An account in the external payment system. */
interface PaymentExternalSystemAdapter {
    suspend fun performPayment(paymentId: UUID, transactionId: UUID, amount: Int, deadline: Long): PaymentResult

    fun admissionCapacity(deadline: Long, now: Long): Int

    fun tryAdmit(): Boolean

    fun price(): Int

    fun isEnabled(): Boolean

    fun close()
}

data class PaymentResult(
    val outcome: PaymentOutcome,
    val transactionId: UUID?,
    val reason: String,
    val sentAt: Long? = null,
)

/**
 * Describes properties of payment-provider accounts.
 */
data class PaymentAccountProperties(
    val serviceName: String,
    val accountName: String,
    val parallelRequests: Int,
    val rateLimitPerSec: Int,
    val price: Int,
    val averageProcessingTime: Duration = Duration.ofSeconds(11),
    val enabled: Boolean,
)

/**
 * Describes response from external service.
 */
class ExternalSysResponse(
    val transactionId: String,
    val paymentId: String,
    val result: Boolean,
    val message: String? = null,
)
