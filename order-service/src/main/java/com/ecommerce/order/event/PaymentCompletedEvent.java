package com.ecommerce.order.event;

import java.time.Instant;
import java.util.UUID;

/** Consumed from topic: payment.completed. */
public record PaymentCompletedEvent(
        UUID orderId,
        String paymentIntentId,
        Instant occurredAt
) {}
