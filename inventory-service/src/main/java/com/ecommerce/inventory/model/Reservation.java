package com.ecommerce.inventory.model;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;
import java.util.UUID;

/**
 * One reservation per order. Keeps reservation state independent of Stock
 * so releasing/confirming is idempotent even if the release event is
 * delivered twice (Kafka at-least-once delivery) — we check this row's
 * status before touching Stock again.
 */
@Entity
@Table(name = "reservations", uniqueConstraints = @UniqueConstraint(columnNames = "orderId"))
@Getter
@Setter
@NoArgsConstructor
public class Reservation {

    @Id
    @GeneratedValue
    private UUID id;

    @Column(nullable = false)
    private UUID orderId;

    @Column(nullable = false)
    private UUID productId;

    @Column(nullable = false)
    private Integer quantity;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private ReservationStatus status;

    @Column(nullable = false)
    private Instant createdAt = Instant.now();

    public Reservation(UUID orderId, UUID productId, Integer quantity) {
        this.orderId = orderId;
        this.productId = productId;
        this.quantity = quantity;
        this.status = ReservationStatus.RESERVED;
    }
}
