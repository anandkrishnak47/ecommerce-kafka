package com.ecommerce.ecommerce_kafka.model;

import jakarta.validation.constraints.*;
import lombok.Data;

/**
 * Incoming REST request body for placing an order.
 * POST /api/orders
 */
@Data
public class OrderRequest {

    @NotBlank(message = "userId cannot be blank")
    private String userId;

    @NotBlank(message = "productId cannot be blank")
    private String productId;

    @Min(value = 1, message = "quantity must be at least 1")
    private int quantity;

    @DecimalMin(value = "0.01", message = "price must be greater than 0")
    private double price;

    private String ipAddress;
    private String paymentMethod;

    @DecimalMin(value = "0.0", message = "discountAmount cannot be negative")
    private Double discountAmount;
}
