package com.ecommerce.order.service;

import com.ecommerce.order.exception.ProductServiceUnavailableException;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * Calls Product Service synchronously to price an order at creation time.
 *
 * Resilience wiring (config lives in application.yml under
 * resilience4j.circuitbreaker / resilience4j.retry, instance name "productService"):
 *  - Retry: 3 attempts, exponential backoff (200ms, 400ms, 800ms) — absorbs
 *    transient blips (a pod restarting, a GC pause) without bothering the caller.
 *  - CircuitBreaker: opens after 50% of the last 10 calls fail, stays open
 *    30s, then allows 3 trial calls (half-open) before fully closing again.
 *    This stops Order Service from hammering an already-struggling Product
 *    Service and from tying up its own threads waiting on a dead dependency.
 *  - fallback runs only after retries are exhausted or the breaker is OPEN.
 */
@Component
@Slf4j
public class ProductServiceClient {

    private final RestClient restClient;

    public ProductServiceClient(@Value("${services.product-service.url}") String productServiceUrl) {
        this.restClient = RestClient.builder().baseUrl(productServiceUrl).build();
    }

    public record ProductPrice(UUID productId, BigDecimal unitPrice, boolean inStock) {}

    @CircuitBreaker(name = "productService", fallbackMethod = "fallbackPrice")
    @Retry(name = "productService")
    public ProductPrice getPrice(UUID productId) {
        return restClient.get()
                .uri("/api/products/{id}/price", productId)
                .retrieve()
                .body(ProductPrice.class);
    }

    // Signature must match getPrice + a trailing Throwable — Resilience4j calls
    // this automatically once retries/circuit-breaker give up.
    private ProductPrice fallbackPrice(UUID productId, Throwable t) {
        log.error("Product Service unavailable for product {}: {}", productId, t.toString());
        throw new ProductServiceUnavailableException(
                "Could not reach Product Service to price product " + productId, t);
    }
}
