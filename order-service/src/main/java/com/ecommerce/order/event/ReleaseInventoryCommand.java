package com.ecommerce.order.event;

import java.time.Instant;
import java.util.UUID;

/** Published by Order Service to topic: inventory.release when a saga must compensate. */
public record ReleaseInventoryCommand(
        UUID orderId,
        UUID productId,
        Integer quantity,
        Instant occurredAt
) {}
