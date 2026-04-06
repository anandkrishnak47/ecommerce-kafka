package com.ecommerce.ecommerce_kafka.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages product stock levels.
 *
 * In production this would talk to a database or Redis.
 * For local dev we use an in-memory ConcurrentHashMap.
 */
@Slf4j
@Service
public class InventoryService {

    // productId → available stock count
    // ConcurrentHashMap is thread-safe for our 3 consumer threads
    private final ConcurrentHashMap<String, Integer> stockLevels
            = new ConcurrentHashMap<>();

    /**
     * Reserves stock for a single product.
     * Called by the consumer for each order.
     */
    public void reserveStock(String productId, int quantity) {
        stockLevels.compute(productId, (id, currentStock) -> {
            // Default to 1000 units if product not yet tracked
            int stock = (currentStock == null) ? 1000 : currentStock;

            if (stock < quantity) {
                throw new IllegalStateException(
                        "Insufficient stock for product [" + productId + "]. " +
                                "Requested: " + quantity + ", Available: " + stock);
            }

            int remaining = stock - quantity;
            log.info("📦 Stock reserved → product={} quantity={} remaining={}",
                    productId, quantity, remaining);
            return remaining;
        });
    }

    /**
     * Batch version — updates multiple products in one call.
     * Called by the batch consumer to reduce individual DB calls.
     */
    public void batchReserveStock(Map<String, Integer> updates) {
        log.info("📦 Batch reserving stock for {} products", updates.size());
        updates.forEach(this::reserveStock);
    }

    /**
     * Returns current stock level for a product.
     * Used by the REST API for stock check endpoint.
     */
    public int getStockLevel(String productId) {
        return stockLevels.getOrDefault(productId, 1000);
    }
}
