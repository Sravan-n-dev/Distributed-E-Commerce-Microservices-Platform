package com.ecommerce.order.exception;

/** Thrown when the idempotency key on a create-order request has already
 *  been used. Returned as 200 with the existing order, not an error, so
 *  a retried request behaves the same as the original one. */
public class DuplicateOrderException extends RuntimeException {
    public DuplicateOrderException(String idempotencyKey) {
        super("Order already exists for idempotency key: " + idempotencyKey);
    }
}
