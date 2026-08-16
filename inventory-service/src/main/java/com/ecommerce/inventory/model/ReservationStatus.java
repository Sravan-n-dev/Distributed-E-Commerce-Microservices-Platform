package com.ecommerce.inventory.model;

public enum ReservationStatus {
    RESERVED,
    RELEASED,   // compensated — stock returned to available pool
    CONFIRMED   // order completed — reservation permanently consumed
}
