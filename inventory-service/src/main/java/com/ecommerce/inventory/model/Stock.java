package com.ecommerce.inventory.model;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.util.UUID;

/**
 * Current stock for a product. availableQuantity is what's sellable right
 * now; reservedQuantity is held against in-flight orders (not yet paid).
 * totalQuantity = availableQuantity + reservedQuantity at all times —
 * enforced in InventoryService, not at the DB layer, so it's visible in
 * one place.
 */
@Entity
@Table(name = "stock")
@Getter
@Setter
@NoArgsConstructor
public class Stock {

    @Id
    private UUID productId;

    @Column(nullable = false)
    private Integer availableQuantity;

    @Column(nullable = false)
    private Integer reservedQuantity = 0;

    @Version // optimistic locking: two concurrent reservations on the same
             // product can't both read-then-write stale stock counts.
    private Long version;

    public Stock(UUID productId, Integer availableQuantity) {
        this.productId = productId;
        this.availableQuantity = availableQuantity;
    }
}
