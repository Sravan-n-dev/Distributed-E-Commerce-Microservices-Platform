package com.ecommerce.inventory.repository;

import com.ecommerce.inventory.model.Stock;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;

import java.util.Optional;
import java.util.UUID;

public interface StockRepository extends JpaRepository<Stock, UUID> {

    /**
     * Pessimistic lock on read: under concurrent reservation attempts for
     * the same product, this serializes the read-check-write instead of
     * relying purely on optimistic @Version retries, which keeps the hot
     * path (a popular product at checkout) from thrashing on OptimisticLockException.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT s FROM Stock s WHERE s.productId = :productId")
    Optional<Stock> findByIdForUpdate(UUID productId);
}
