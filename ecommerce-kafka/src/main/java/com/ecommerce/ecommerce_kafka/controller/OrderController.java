package com.ecommerce.ecommerce_kafka.controller;

import com.ecommerce.ecommerce_kafka.model.Order;
import com.ecommerce.ecommerce_kafka.model.OrderRequest;
import com.ecommerce.ecommerce_kafka.model.OrderResponse;
import com.ecommerce.ecommerce_kafka.producer.OrderProducer;
import com.ecommerce.ecommerce_kafka.service.InventoryService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Slf4j
@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderProducer orderProducer;
    private final InventoryService inventoryService;

    // -------------------------------------------------------
    // POST /api/orders — place a single order
    // -------------------------------------------------------

    /**
     * Example request body:
     * {
     *   "userId": "user-123",
     *   "productId": "prod-456",
     *   "quantity": 2,
     *   "price": 49.99,
     *   "paymentMethod": "CREDIT_CARD"
     * }
     */
    @PostMapping
    public ResponseEntity<OrderResponse> placeOrder(
            @Valid @RequestBody OrderRequest request) {

        // Build the domain Order from the request
        Order order = Order.builder()
                .orderId(UUID.randomUUID().toString())
                .userId(request.getUserId())
                .productId(request.getProductId())
                .quantity(request.getQuantity())
                .price(request.getPrice())
                .totalAmount(request.getQuantity() * request.getPrice())
                .currency("USD")
                .status(Order.OrderStatus.PLACED)
                .timestamp(Instant.now())
                .ipAddress(request.getIpAddress())
                .paymentMethod(request.getPaymentMethod())
                .discountAmount(request.getDiscountAmount())
                .build();

        // Send to Kafka (async — returns immediately)
        orderProducer.sendOrder(order);

        return ResponseEntity.accepted().body(
                new OrderResponse(
                        order.getOrderId(),
                        "ACCEPTED",
                        "Order submitted for processing"
                )
        );
    }

    // -------------------------------------------------------
    // POST /api/orders/batch — place multiple orders at once
    // -------------------------------------------------------
    @PostMapping("/batch")
    public ResponseEntity<OrderResponse> placeBatchOrders(
            @Valid @RequestBody List<OrderRequest> requests) {

        List<Order> orders = requests.stream()
                .map(req -> Order.builder()
                        .orderId(UUID.randomUUID().toString())
                        .userId(req.getUserId())
                        .productId(req.getProductId())
                        .quantity(req.getQuantity())
                        .price(req.getPrice())
                        .totalAmount(req.getQuantity() * req.getPrice())
                        .currency("USD")
                        .status(Order.OrderStatus.PLACED)
                        .timestamp(Instant.now())
                        .ipAddress(req.getIpAddress())
                        .paymentMethod(req.getPaymentMethod())
                        .build())
                .toList();

        orderProducer.sendOrderBatch(orders);

        return ResponseEntity.accepted().body(
                new OrderResponse(
                        "BATCH",
                        "ACCEPTED",
                        orders.size() + " orders submitted for processing"
                )
        );
    }

    // -------------------------------------------------------
    // GET /api/orders/stock/{productId} — check stock level
    // -------------------------------------------------------
    @GetMapping("/stock/{productId}")
    public ResponseEntity<String> checkStock(@PathVariable String productId) {
        int stock = inventoryService.getStockLevel(productId);
        return ResponseEntity.ok("Product [" + productId + "] stock: " + stock + " units");
    }
}
