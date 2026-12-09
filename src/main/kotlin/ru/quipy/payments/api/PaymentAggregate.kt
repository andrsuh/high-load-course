package ru.quipy.payments.api

import ru.quipy.core.annotations.AggregateType
import ru.quipy.domain.Aggregate

const val PAYMENT_TABLE = "aggregate-payment"

@AggregateType(aggregateEventsTableName = PAYMENT_TABLE)
class PaymentAggregate : Aggregate