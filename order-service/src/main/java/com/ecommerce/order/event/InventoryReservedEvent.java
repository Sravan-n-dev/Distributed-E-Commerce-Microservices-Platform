package com.ecommerce.order.event;

import java.time.Instant;
import java.util.UUID;

/** Consumed from topic: inventory.reserved (published by Inventory Service). */
public record InventoryReservedEvent(
        UUID orderId,
        UUID productId,
        Integer quantity,
        UUID reservationId,
        Instant occurredAt
) {}
