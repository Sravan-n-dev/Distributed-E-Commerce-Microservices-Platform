package com.ecommerce.order.service;

import com.ecommerce.order.dto.CreateOrderRequest;
import com.ecommerce.order.dto.OrderResponse;
import com.ecommerce.order.exception.OrderNotFoundException;
import com.ecommerce.order.model.Order;
import com.ecommerce.order.model.OrderStatus;
import com.ecommerce.order.repository.OrderRepository;
import com.ecommerce.order.saga.OrderSagaOrchestrator;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class OrderService {

    private final OrderRepository orderRepository;
    private final ProductServiceClient productServiceClient;
    private final OrderSagaOrchestrator sagaOrchestrator;

    /**
     * Creates the order and kicks off the saga. Idempotent: if this
     * idempotencyKey was already used, returns the existing order instead
     * of creating a second one — this is what makes it safe for a client
     * to retry a POST that timed out without knowing if it succeeded.
     */
    @Transactional
    public OrderResponse createOrder(CreateOrderRequest request) {
        var existing = orderRepository.findByIdempotencyKey(request.idempotencyKey());
        if (existing.isPresent()) {
            log.info("Idempotent replay for key {} -> returning existing order {}",
                    request.idempotencyKey(), existing.get().getId());
            return OrderResponse.from(existing.get());
        }

        // Synchronous call, protected by circuit breaker + retry (see ProductServiceClient).
        // We price at order-creation time rather than trusting a client-supplied
        // amount, since the client is untrusted input.
        ProductServiceClient.ProductPrice price = productServiceClient.getPrice(request.productId());

        Order order = Order.builder()
                .userId(request.userId())
                .productId(request.productId())
                .quantity(request.quantity())
                .totalAmount(price.unitPrice().multiply(java.math.BigDecimal.valueOf(request.quantity())))
                .status(OrderStatus.PENDING)
                .idempotencyKey(request.idempotencyKey())
                .createdAt(Instant.now())
                .build();

        order = orderRepository.save(order);
        log.info("Order {} created, status PENDING", order.getId());

        // Publishes order.created; Inventory Service picks it up from here.
        // The rest of the flow is driven asynchronously by OrderSagaOrchestrator's
        // @KafkaListener methods, not by this method.
        sagaOrchestrator.startSaga(order);

        return OrderResponse.from(order);
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrder(UUID orderId) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new OrderNotFoundException(orderId));
        return OrderResponse.from(order);
    }
}
