package com.ecommerce.inventory.controller;

import com.ecommerce.inventory.model.Stock;
import com.ecommerce.inventory.repository.StockRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

/**
 * Admin/seeding endpoints — in a real deployment this would be behind an
 * internal-only route in the API Gateway, not exposed publicly. Useful
 * locally for seeding stock so you can exercise the saga end-to-end.
 */
@RestController
@RequestMapping("/api/v1/stock")
@RequiredArgsConstructor
public class StockController {

    private final StockRepository stockRepository;

    @PostMapping
    public ResponseEntity<Stock> createOrUpdateStock(@RequestBody SeedStockRequest request) {
        Stock stock = stockRepository.findById(request.productId())
                .orElse(new Stock(request.productId(), 0));
        stock.setAvailableQuantity(request.availableQuantity());
        return ResponseEntity.status(HttpStatus.OK).body(stockRepository.save(stock));
    }

    @GetMapping("/{productId}")
    public ResponseEntity<Stock> getStock(@PathVariable UUID productId) {
        return stockRepository.findById(productId)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    public record SeedStockRequest(UUID productId, Integer availableQuantity) {}
}
