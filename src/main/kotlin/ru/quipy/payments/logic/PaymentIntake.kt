package ru.quipy.payments.logic

import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression
import org.springframework.stereotype.Service
import ru.quipy.apigateway.APIController.Order
import java.util.UUID
import java.util.concurrent.CompletableFuture

interface PaymentIntake {
    /** A full intake returns null. A successful future acknowledges the stored payment. */
    fun submit(order: Order, paymentId: UUID, deadline: Long): CompletableFuture<Long>?
}

@Service
@ConditionalOnExpression("'\${payment.accounts}' != 'acc-12'")
class SinglePaymentIntake(
    private val limiter: IncomingPaymentLimiter,
    private val payer: OrderPayer,
) : PaymentIntake {
    override fun submit(order: Order, paymentId: UUID, deadline: Long): CompletableFuture<Long>? {
        if (!limiter.tryAcquire(deadline, order.timeCreated)) return null
        return CompletableFuture.completedFuture(payer.processPayment(order.id, order.price, paymentId, deadline))
    }
}
