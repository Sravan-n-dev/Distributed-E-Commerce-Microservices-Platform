package com.ecommerce.order.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

import java.util.UUID;

/** What a client POSTs to /api/orders. idempotencyKey is caller-supplied
 *  (e.g. generated client-side per checkout click) so a retried request
 *  never creates a duplicate order or double-charges the card. */
public record CreateOrderRequest(
        @NotNull UUID userId,
        @NotNull UUID productId,
        @Min(1) Integer quantity,
        @NotNull String idempotencyKey
) {}
