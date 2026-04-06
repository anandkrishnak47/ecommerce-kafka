package com.ecommerce.ecommerce_kafka.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Holds aggregated sales metrics per product per time window.
 * This is what gets written to the analytics topic.
 *
 * Example:
 *   productId    = "prod-456"
 *   orderCount   = 42
 *   totalRevenue = 2099.58
 *   totalUnits   = 84
 *   windowStart  = 1709123400000  (epoch ms)
 *   windowEnd    = 1709123700000  (epoch ms, 5 min later)
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class SalesMetrics {
    private String productId;
    private long orderCount;
    private double totalRevenue;
    private long totalUnits;
    private long windowStart;
    private long windowEnd;

    /**
     * Converts to JSON string for writing to the analytics topic.
     * In production use Jackson ObjectMapper instead of manual JSON.
     */
    public String toJson() {
        return String.format(
                "{\"productId\":\"%s\",\"orderCount\":%d," +
                        "\"totalRevenue\":%.2f,\"totalUnits\":%d," +
                        "\"windowStart\":%d,\"windowEnd\":%d}",
                productId, orderCount, totalRevenue,
                totalUnits, windowStart, windowEnd
        );
    }
}
