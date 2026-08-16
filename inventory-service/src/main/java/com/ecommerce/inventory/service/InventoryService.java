package com.ecommerce.inventory.service;

import com.ecommerce.inventory.event.*;
import com.ecommerce.inventory.model.Reservation;
import com.ecommerce.inventory.model.ReservationStatus;
import com.ecommerce.inventory.model.Stock;
import com.ecommerce.inventory.repository.ReservationRepository;
import com.ecommerce.inventory.repository.StockRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Optional;

@Service
@RequiredArgsConstructor
@Slf4j
public class InventoryService {

    private final StockRepository stockRepository;
    private final ReservationRepository reservationRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    private static final String TOPIC_RESERVED = "inventory.reserved";
    private static final String TOPIC_RESERVATION_FAILED = "inventory.reservation-failed";
    private static final String TOPIC_RELEASED = "inventory.released";

    /**
     * Reserve stock for an order. Idempotent: if this orderId was already
     * processed (Kafka redelivered order.created), we don't double-decrement
     * available stock — we just re-publish the original outcome.
     */
    @Transactional
    public void reserve(OrderCreatedEvent event) {
        Optional<Reservation> existing = reservationRepository.findByOrderId(event.orderId());
        if (existing.isPresent()) {
            log.info("Order {} already has a reservation ({}) — skipping, redelivery no-op",
                    event.orderId(), existing.get().getStatus());
            replayOutcome(existing.get());
            return;
        }

        // Pessimistic write lock: two orders for the same hot product can't
        // both read "5 available" and both decrement past zero.
        Stock stock = stockRepository.findByIdForUpdate(event.productId())
                .orElse(null);

        if (stock == null || stock.getAvailableQuantity() < event.quantity()) {
            String reason = stock == null ? "product not found" : "insufficient stock";
            publishFailure(event, reason);
            return;
        }

        stock.setAvailableQuantity(stock.getAvailableQuantity() - event.quantity());
        stock.setReservedQuantity(stock.getReservedQuantity() + event.quantity());
        stockRepository.save(stock);

        Reservation reservation = new Reservation(event.orderId(), event.productId(), event.quantity());
        reservationRepository.save(reservation);

        InventoryReservedEvent out = new InventoryReservedEvent(
                event.orderId(), event.productId(), event.quantity(), reservation.getId(), Instant.now());
        kafkaTemplate.send(TOPIC_RESERVED, event.orderId().toString(), out);
        log.info("Reserved {} units of product {} for order {}",
                event.quantity(), event.productId(), event.orderId());
    }

    /**
     * Compensating action: release a reservation back to available stock.
     * Idempotent — a RELEASED or CONFIRMED reservation is a no-op, so a
     * duplicate compensation command (retry, redelivery) can't double-credit stock.
     */
    @Transactional
    public void release(ReleaseInventoryCommand command) {
        Reservation reservation = reservationRepository.findByOrderId(command.orderId()).orElse(null);
        if (reservation == null) {
            log.warn("Release requested for unknown order {} — nothing to compensate", command.orderId());
            return;
        }
        if (reservation.getStatus() != ReservationStatus.RESERVED) {
            log.info("Reservation for order {} already {} — release is a no-op",
                    command.orderId(), reservation.getStatus());
            return;
        }

        Stock stock = stockRepository.findByIdForUpdate(reservation.getProductId())
                .orElseThrow(() -> new IllegalStateException("Stock row missing for product " + reservation.getProductId()));

        stock.setAvailableQuantity(stock.getAvailableQuantity() + reservation.getQuantity());
        stock.setReservedQuantity(stock.getReservedQuantity() - reservation.getQuantity());
        stockRepository.save(stock);

        reservation.setStatus(ReservationStatus.RELEASED);
        reservationRepository.save(reservation);

        InventoryReleasedEvent out = new InventoryReleasedEvent(
                reservation.getOrderId(), reservation.getProductId(), reservation.getQuantity(), Instant.now());
        kafkaTemplate.send(TOPIC_RELEASED, reservation.getOrderId().toString(), out);
        log.info("Released reservation for order {} ({} units of product {})",
                command.orderId(), reservation.getQuantity(), reservation.getProductId());
    }

    /** Order confirmed and paid — reservation is permanently consumed, not returned to pool. */
    @Transactional
    public void confirm(java.util.UUID orderId) {
        Reservation reservation = reservationRepository.findByOrderId(orderId).orElse(null);
        if (reservation == null || reservation.getStatus() != ReservationStatus.RESERVED) return;

        Stock stock = stockRepository.findByIdForUpdate(reservation.getProductId())
                .orElseThrow(() -> new IllegalStateException("Stock row missing for product " + reservation.getProductId()));
        stock.setReservedQuantity(stock.getReservedQuantity() - reservation.getQuantity());
        stockRepository.save(stock);

        reservation.setStatus(ReservationStatus.CONFIRMED);
        reservationRepository.save(reservation);
        log.info("Confirmed reservation for order {} — stock permanently consumed", orderId);
    }

    private void publishFailure(OrderCreatedEvent event, String reason) {
        InventoryReservationFailedEvent out = new InventoryReservationFailedEvent(
                event.orderId(), event.productId(), reason, Instant.now());
        kafkaTemplate.send(TOPIC_RESERVATION_FAILED, event.orderId().toString(), out);
        log.info("Reservation failed for order {}: {}", event.orderId(), reason);
    }

    private void replayOutcome(Reservation reservation) {
        if (reservation.getStatus() == ReservationStatus.RESERVED) {
            InventoryReservedEvent out = new InventoryReservedEvent(
                    reservation.getOrderId(), reservation.getProductId(),
                    reservation.getQuantity(), reservation.getId(), Instant.now());
            kafkaTemplate.send(TOPIC_RESERVED, reservation.getOrderId().toString(), out);
        }
        // RELEASED/CONFIRMED: original event was already published when that
        // transition happened — nothing further to replay.
    }
}
