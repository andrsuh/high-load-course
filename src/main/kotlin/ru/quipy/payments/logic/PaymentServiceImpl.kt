package ru.quipy.payments.logic

import jakarta.annotation.PreDestroy
import org.springframework.stereotype.Service

@Service
class PaymentSystemImpl(private val paymentAccounts: List<PaymentExternalSystemAdapter>) : PaymentService {
    private val selectedAccount = paymentAccounts.filter { it.isEnabled() }.minByOrNull { it.price() }

    override fun selectAccount(): PaymentExternalSystemAdapter? = selectedAccount

    @PreDestroy
    fun closeAccounts() = paymentAccounts.forEach { it.close() }
}
