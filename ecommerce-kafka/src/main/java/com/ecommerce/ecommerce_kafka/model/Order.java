package com.ecommerce.ecommerce_kafka.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * Internal domain model for an Order.
 *
 * Separation of concerns:
 *   Order (this class)   → used inside the application (REST, service layer)
 *   OrderEvent (Avro)    → used only for Kafka serialization/deserialization
 *
 * Why keep them separate?
 * → Your REST API shape can evolve independently of the Kafka schema.
 * → Avro classes are auto-generated and shouldn't be modified.
 * → Easier to add validation annotations here without affecting Kafka.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Order {

    private String orderId;
    private String userId;
    private String productId;
    private int quantity;
    private double price;
    private double totalAmount;
    private String currency;
    private OrderStatus status;
    private Instant timestamp;
    private String ipAddress;
    private String paymentMethod;
    private Double discountAmount;  // null means no discount (v2 field)

    public enum OrderStatus {
        PLACED,
        CONFIRMED,
        SHIPPED,
        DELIVERED,
        CANCELLED,
        FRAUD_SUSPECTED
    }
}
