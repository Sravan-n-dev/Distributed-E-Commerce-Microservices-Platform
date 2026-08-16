package com.ecommerce.order.event;

import java.time.Instant;
import java.util.UUID;

/** Consumed from topic: payment.failed. Triggers compensation of the inventory reservation. */
public record PaymentFailedEvent(
        UUID orderId,
        String reason,
        Instant occurredAt
) {}
