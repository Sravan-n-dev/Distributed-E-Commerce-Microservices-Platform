package com.ecommerce.inventory.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Consumed from topic: order.created (published by Order Service). */
public record OrderCreatedEvent(
        UUID orderId, UUID userId, UUID productId, Integer quantity,
        BigDecimal totalAmount, String idempotencyKey, Instant occurredAt
) {}
