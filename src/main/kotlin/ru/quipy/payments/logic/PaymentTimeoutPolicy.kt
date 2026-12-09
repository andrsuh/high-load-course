package ru.quipy.payments.logic

import java.net.http.HttpTimeoutException
import java.time.Duration

internal class PaymentTimeoutPolicy(averageProcessingTime: Duration) {
    val maxRequestTimeout: Duration = averageProcessingTime.multipliedBy(2)

    fun providerTimeout(remainingMillis: Long): Duration =
        minOf(maxRequestTimeout, Duration.ofMillis(remainingMillis))
}

internal data class PaymentProviderResponse(val body: ExternalSysResponse, val status: Int) {
    val isTimeout: Boolean
        get() = status == 408 && !body.result && body.message == "Timeout"
}

internal fun isPaymentRequestTimeout(error: Exception): Boolean =
    error is HttpTimeoutException
