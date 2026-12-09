package ru.quipy.payments.logic

import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Tags
import io.micrometer.core.instrument.binder.jvm.ExecutorServiceMetrics
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.atomic.AtomicInteger

@Component
class PaymentExecutorMetrics(
    private val meterRegistry: MeterRegistry,
    @param:Value("\${payment.service-name}") private val serviceName: String,
) {
    private val tags = Tags.of("service", serviceName)
    private val rejections = listOf("no_account", "deadline", "capacity", "rate", "executor").associateWith { reason ->
        meterRegistry.counter("payments.admission.rejections", tags.and("reason", reason))
    }

    fun bindTo(executor: ThreadPoolExecutor, inFlight: AtomicInteger) {
        Gauge.builder("payments.accepted.inflight", inFlight) { it.get().toDouble() }
            .description("Reserved payments awaiting admission, dispatch or final outcome")
            .tags(tags).register(meterRegistry)
        ExecutorServiceMetrics(
            executor,
            "payment-submission-executor",
            tags,
        ).bindTo(meterRegistry)
    }

    fun rejected(reason: String) = rejections.getValue(reason).increment()

    fun finished(reason: String) = meterRegistry.counter("payments.finished", tags.and("reason", reason)).increment()
}
