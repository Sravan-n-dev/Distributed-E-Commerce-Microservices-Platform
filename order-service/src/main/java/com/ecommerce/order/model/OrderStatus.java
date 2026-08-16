package com.ecommerce.order.model;

/**
 * Saga state machine for the order-placement flow.
 *
 * Happy path:
 *   PENDING -> INVENTORY_RESERVED -> PAYMENT_COMPLETED -> CONFIRMED
 *
 * Compensation paths (triggered by any failure event):
 *   INVENTORY_RESERVED, payment fails  -> COMPENSATING_INVENTORY -> CANCELLED
 *   PENDING, reservation fails         -> CANCELLED (nothing to compensate yet)
 *   CONFIRMED, downstream fulfillment
 *     fails post-hoc (rare)            -> COMPENSATING_PAYMENT -> COMPENSATING_INVENTORY -> CANCELLED
 *
 * Compensation always unwinds in reverse order of the forward steps —
 * this is what avoids needing 2PC/distributed locks across services.
 */
public enum OrderStatus {
    PENDING,
    INVENTORY_RESERVED,
    PAYMENT_COMPLETED,
    CONFIRMED,
    COMPENSATING_PAYMENT,
    COMPENSATING_INVENTORY,
    CANCELLED,
    FAILED
}
