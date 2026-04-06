package com.ecommerce.ecommerce_kafka.model;

import com.ecommerce.avro.OrderEvent;
import com.ecommerce.avro.OrderStatus;
import org.springframework.stereotype.Component;

import java.time.Instant;

/**
 * Converts between the domain Order model and the Avro OrderEvent.
 *
 * Rule of thumb:
 *   toAvro()   → called by the Producer before sending to Kafka
 *   toDomain() → called by the Consumer after receiving from Kafka
 */
@Component
public class OrderMapper {

    /**
     * Domain Order → Avro OrderEvent (for producing to Kafka)
     */
    public OrderEvent toAvro(Order order) {
        return OrderEvent.newBuilder()
                .setOrderId(order.getOrderId())
                .setUserId(order.getUserId())
                .setProductId(order.getProductId())
                .setQuantity(order.getQuantity())
                .setPrice(order.getPrice())
                .setTotalAmount(order.getTotalAmount())
                .setCurrency(order.getCurrency() != null ? order.getCurrency() : "USD")
                .setOrderStatus(OrderStatus.valueOf(order.getStatus().name()))
                .setTimestamp(order.getTimestamp().toEpochMilli())
                .setIpAddress(order.getIpAddress())
                .setPaymentMethod(order.getPaymentMethod())
                .setDiscountAmount(order.getDiscountAmount())
                .build();
    }

    /**
     * Avro OrderEvent → Domain Order (for consuming from Kafka)
     */
    public Order toDomain(OrderEvent event) {
        return Order.builder()
                .orderId(event.getOrderId().toString())
                .userId(event.getUserId().toString())
                .productId(event.getProductId().toString())
                .quantity(event.getQuantity())
                .price(event.getPrice())
                .totalAmount(event.getTotalAmount())
                .currency(event.getCurrency().toString())
                .status(Order.OrderStatus.valueOf(event.getOrderStatus().name()))
                .timestamp(Instant.ofEpochMilli(event.getTimestamp()))
                .ipAddress(event.getIpAddress() != null
                        ? event.getIpAddress().toString() : null)
                .paymentMethod(event.getPaymentMethod() != null
                        ? event.getPaymentMethod().toString() : null)
                .discountAmount(event.getDiscountAmount() != null
                        ? (Double) event.getDiscountAmount() : null)
                .build();
    }
}
