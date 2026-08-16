package com.ecommerce.inventory.event;

import java.time.Instant;
import java.util.UUID;

/** Published to topic: inventory.released once a compensation completes. */
public record InventoryReleasedEvent(
        UUID orderId, UUID productId, Integer quantity, Instant occurredAt
) {}
