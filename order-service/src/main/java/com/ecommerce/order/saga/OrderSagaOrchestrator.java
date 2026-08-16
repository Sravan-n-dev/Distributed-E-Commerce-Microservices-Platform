package com.ecommerce.order.saga;

import com.ecommerce.order.event.*;
import com.ecommerce.order.model.Order;
import com.ecommerce.order.model.OrderStatus;
import com.ecommerce.order.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

/**
 * Orchestration-based saga (as opposed to choreography) — this class is the
 * single place that knows the whole reserve -> pay -> fulfill flow and its
 * reverse. Each downstream service only knows how to do its own step and
 * its own compensation; it never talks to another downstream service directly.
 *
 * Why orchestration over 2PC: 2PC holds locks across all participants until
 * every participant votes commit, so one slow/down service blocks everyone
 * and a coordinator crash can leave participants blocked indefinitely. Saga
 * trades strict atomicity for availability — each local transaction commits
 * immediately, and failures are undone with compensating actions instead of
 * a rollback, so no cross-service locks are ever held.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OrderSagaOrchestrator {

    private final OrderRepository orderRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    private static final String TOPIC_ORDER_CREATED = "order.created";
    private static final String TOPIC_INVENTORY_RELEASE = "inventory.release";
    private static final String TOPIC_PAYMENT_REFUND = "payment.refund";

    // ---------------------------------------------------------------
    // Step 0: kick off the saga (called by OrderService after PENDING
    // order is persisted in the same DB transaction).
    // ---------------------------------------------------------------
    public void startSaga(Order order) {
        OrderCreatedEvent event = new OrderCreatedEvent(
                order.getId(), order.getUserId(), order.getProductId(),
                order.getQuantity(), order.getTotalAmount(),
                order.getIdempotencyKey(), Instant.now());

        // Keyed by orderId so all events for one order land on the same
        // partition and are processed in order by any given consumer.
        kafkaTemplate.send(TOPIC_ORDER_CREATED, order.getId().toString(), event);
        log.info("Saga started for order {}", order.getId());
    }

    // ---------------------------------------------------------------
    // Step 1 -> 2: inventory reserved, now request payment.
    // Payment Service listens on payment.request itself, we just flip status here.
    // ---------------------------------------------------------------
    @KafkaListener(topics = "inventory.reserved", groupId = "order-service")
    @Transactional
    public void onInventoryReserved(InventoryReservedEvent event,
                                     @Header(KafkaHeaders.RECEIVED_KEY) String key) {
        Order order = getOrderOrThrow(event.orderId());

        if (order.getStatus() != OrderStatus.PENDING) {
            log.warn("Ignoring InventoryReservedEvent for order {} in unexpected state {}",
                    order.getId(), order.getStatus());
            return; // idempotent no-op on duplicate delivery
        }

        order.setStatus(OrderStatus.INVENTORY_RESERVED);
        order.setUpdatedAt(Instant.now());
        orderRepository.save(order);
        log.info("Order {} -> INVENTORY_RESERVED", order.getId());
        // Payment Service independently listens to inventory.reserved and
        // initiates the charge; Order Service just tracks state here.
    }

    @KafkaListener(topics = "inventory.reservation-failed", groupId = "order-service")
    @Transactional
    public void onInventoryReservationFailed(InventoryReservationFailedEvent event) {
        Order order = getOrderOrThrow(event.orderId());
        if (order.getStatus() != OrderStatus.PENDING) return;

        // Nothing to compensate yet — reservation never happened.
        order.setStatus(OrderStatus.CANCELLED);
        order.setFailureReason("Inventory reservation failed: " + event.reason());
        order.setUpdatedAt(Instant.now());
        orderRepository.save(order);
        log.info("Order {} -> CANCELLED (inventory reservation failed: {})",
                order.getId(), event.reason());
    }

    // ---------------------------------------------------------------
    // Step 2 -> 3: payment completed, order confirmed.
    // ---------------------------------------------------------------
    @KafkaListener(topics = "payment.completed", groupId = "order-service")
    @Transactional
    public void onPaymentCompleted(PaymentCompletedEvent event) {
        Order order = getOrderOrThrow(event.orderId());
        if (order.getStatus() != OrderStatus.INVENTORY_RESERVED) {
            log.warn("Ignoring PaymentCompletedEvent for order {} in state {}",
                    order.getId(), order.getStatus());
            return;
        }

        order.setStatus(OrderStatus.CONFIRMED);
        order.setUpdatedAt(Instant.now());
        orderRepository.save(order);
        log.info("Order {} -> CONFIRMED", order.getId());
        // Notification Service listens to order.confirmed independently
        // (published by OrderService.confirm(), not duplicated here).
    }

    // ---------------------------------------------------------------
    // Step 2 failure: payment failed -> compensate by releasing inventory.
    // This is the compensating transaction — the whole reason a saga
    // doesn't need 2PC locks: the undo is just another forward action.
    // ---------------------------------------------------------------
    @KafkaListener(topics = "payment.failed", groupId = "order-service")
    @Transactional
    public void onPaymentFailed(PaymentFailedEvent event) {
        Order order = getOrderOrThrow(event.orderId());
        if (order.getStatus() != OrderStatus.INVENTORY_RESERVED) {
            log.warn("Ignoring PaymentFailedEvent for order {} in state {}",
                    order.getId(), order.getStatus());
            return;
        }

        order.setStatus(OrderStatus.COMPENSATING_INVENTORY);
        order.setFailureReason("Payment failed: " + event.reason());
        order.setUpdatedAt(Instant.now());
        orderRepository.save(order);

        ReleaseInventoryCommand cmd = new ReleaseInventoryCommand(
                order.getId(), order.getProductId(), order.getQuantity(), Instant.now());
        kafkaTemplate.send(TOPIC_INVENTORY_RELEASE, order.getId().toString(), cmd);
        log.info("Order {} -> COMPENSATING_INVENTORY (payment failed: {})",
                order.getId(), event.reason());
    }

    // ---------------------------------------------------------------
    // Compensation confirmation: inventory released -> saga fully unwound.
    // ---------------------------------------------------------------
    @KafkaListener(topics = "inventory.released", groupId = "order-service")
    @Transactional
    public void onInventoryReleased(InventoryReservedEvent event) {
        Order order = getOrderOrThrow(event.orderId());
        if (order.getStatus() != OrderStatus.COMPENSATING_INVENTORY) return;

        order.setStatus(OrderStatus.CANCELLED);
        order.setUpdatedAt(Instant.now());
        orderRepository.save(order);
        log.info("Order {} -> CANCELLED (compensation complete)", order.getId());
    }

    // ---------------------------------------------------------------
    // Rare path: a CONFIRMED order needs to unwind post-hoc (e.g. fraud
    // check flags it after the fact). Unwinds in reverse: refund first,
    // then release inventory once the refund is confirmed.
    // ---------------------------------------------------------------
    @Transactional
    public void cancelConfirmedOrder(UUID orderId, String reason, String paymentIntentId) {
        Order order = getOrderOrThrow(orderId);
        if (order.getStatus() != OrderStatus.CONFIRMED) {
            throw new IllegalStateException("Can only cancel CONFIRMED orders, was " + order.getStatus());
        }

        order.setStatus(OrderStatus.COMPENSATING_PAYMENT);
        order.setFailureReason(reason);
        order.setUpdatedAt(Instant.now());
        orderRepository.save(order);

        RefundPaymentCommand cmd = new RefundPaymentCommand(orderId, paymentIntentId, Instant.now());
        kafkaTemplate.send(TOPIC_PAYMENT_REFUND, orderId.toString(), cmd);
        log.info("Order {} -> COMPENSATING_PAYMENT ({})", orderId, reason);
    }

    @KafkaListener(topics = "payment.refunded", groupId = "order-service")
    @Transactional
    public void onPaymentRefunded(PaymentCompletedEvent event) {
        Order order = getOrderOrThrow(event.orderId());
        if (order.getStatus() != OrderStatus.COMPENSATING_PAYMENT) return;

        order.setStatus(OrderStatus.COMPENSATING_INVENTORY);
        order.setUpdatedAt(Instant.now());
        orderRepository.save(order);

        ReleaseInventoryCommand cmd = new ReleaseInventoryCommand(
                order.getId(), order.getProductId(), order.getQuantity(), Instant.now());
        kafkaTemplate.send(TOPIC_INVENTORY_RELEASE, order.getId().toString(), cmd);
        log.info("Order {} -> COMPENSATING_INVENTORY (refund confirmed)", order.getId());
    }

    private Order getOrderOrThrow(UUID orderId) {
        return orderRepository.findById(orderId)
                .orElseThrow(() -> new IllegalStateException("Order not found: " + orderId));
    }
}
