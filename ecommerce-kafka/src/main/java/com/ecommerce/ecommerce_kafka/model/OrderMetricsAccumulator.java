package com.ecommerce.ecommerce_kafka.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;

/**
 * Mutable accumulator used inside the Kafka Streams state store.
 *
 * WHY A SEPARATE CLASS FROM SalesMetrics?
 * → SalesMetrics is the final OUTPUT (written to analytics topic)
 * → This class is the intermediate STATE (lives in RocksDB store)
 * → We need a mutable object that we can keep adding to as
 *   new orders arrive within the same time window.
 *
 * State store lifecycle:
 *   1. New window starts → createAccumulator() → empty accumulator
 *   2. Order arrives     → add() → update running totals
 *   3. Window closes     → getResult() → emit final SalesMetrics
 *   4. App restarts      → state restored from Kafka changelog topic
 */
@Data
public class OrderMetricsAccumulator {

    private long orderCount;
    private double totalRevenue;
    private long totalUnits;

    // No-arg constructor for Kafka Streams initializer: OrderMetricsAccumulator::new
    public OrderMetricsAccumulator() {
        this.orderCount   = 0L;
        this.totalRevenue = 0.0;
        this.totalUnits   = 0L;
    }

    // All-arg constructor for Jackson deserialization from state store
    @JsonCreator
    public OrderMetricsAccumulator(
            @JsonProperty("orderCount")   long orderCount,
            @JsonProperty("totalRevenue") double totalRevenue,
            @JsonProperty("totalUnits")   long totalUnits) {
        this.orderCount   = orderCount;
        this.totalRevenue = totalRevenue;
        this.totalUnits   = totalUnits;
    }

    /**
     * Called by the Streams aggregator for each new order in the window.
     *
     * @param amount   order.getTotalAmount() — double
     * @param quantity order.getQuantity()    — int (Avro generates int for Avro "int" type)
     */
    public void add(double amount, int quantity) {
        this.orderCount++;
        this.totalRevenue += amount;
        this.totalUnits   += quantity;
    }

    /**
     * Called when merging two accumulators (e.g. during partition rebalance).
     */
    public void merge(OrderMetricsAccumulator other) {
        this.orderCount   += other.orderCount;
        this.totalRevenue += other.totalRevenue;
        this.totalUnits   += other.totalUnits;
    }
}
