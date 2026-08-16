package com.ecommerce.order.exception;

/** Thrown when the circuit breaker to Product Service is OPEN or the call
 *  fails after retries — surfaced as 503 so the client knows to back off. */
public class ProductServiceUnavailableException extends RuntimeException {
    public ProductServiceUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
