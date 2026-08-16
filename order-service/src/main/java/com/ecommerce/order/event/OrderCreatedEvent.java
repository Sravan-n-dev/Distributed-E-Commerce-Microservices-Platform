package com.ecommerce.order.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Published by Order Service after PENDING order is persisted. Topic: order.created */
public record OrderCreatedEvent(
        UUID orderId,
        UUID userId,
        UUID productId,
        Integer quantity,
        BigDecimal totalAmount,
        String idempotencyKey,
        Instant occurredAt
) {}
