package com.ecommerce.ecommerce_kafka.model;

import lombok.AllArgsConstructor;
import lombok.Data;

/**
 * Response returned after successfully submitting an order.
 */
@Data
@AllArgsConstructor
public class OrderResponse {

    private String orderId;
    private String status;
    private String message;
}
