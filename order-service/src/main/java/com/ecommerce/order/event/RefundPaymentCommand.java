package com.ecommerce.order.event;

import java.time.Instant;
import java.util.UUID;

/** Published by Order Service to topic: payment.refund when a confirmed order must unwind. */
public record RefundPaymentCommand(
        UUID orderId,
        String paymentIntentId,
        Instant occurredAt
) {}
