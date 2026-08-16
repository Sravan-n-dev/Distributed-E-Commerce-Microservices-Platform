package com.ecommerce.inventory.event;

import java.time.Instant;
import java.util.UUID;

/** Consumed from topic: inventory.release (compensation command from Order Service). */
public record ReleaseInventoryCommand(
        UUID orderId, UUID productId, Integer quantity, Instant occurredAt
) {}
