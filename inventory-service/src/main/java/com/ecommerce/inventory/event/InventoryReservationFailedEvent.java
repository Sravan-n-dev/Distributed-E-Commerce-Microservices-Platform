package com.ecommerce.inventory.event;

import java.time.Instant;
import java.util.UUID;

/** Published to topic: inventory.reservation-failed (e.g. out of stock). */
public record InventoryReservationFailedEvent(
        UUID orderId, UUID productId, String reason, Instant occurredAt
) {}
