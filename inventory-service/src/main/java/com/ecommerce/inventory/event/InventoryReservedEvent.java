package com.ecommerce.inventory.event;

import java.time.Instant;
import java.util.UUID;

/** Published to topic: inventory.reserved on successful reservation. */
public record InventoryReservedEvent(
        UUID orderId, UUID productId, Integer quantity, UUID reservationId, Instant occurredAt
) {}
