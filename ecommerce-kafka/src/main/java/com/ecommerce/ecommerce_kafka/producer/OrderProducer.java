package com.ecommerce.ecommerce_kafka.producer;

import com.ecommerce.avro.OrderEvent;
import com.ecommerce.ecommerce_kafka.model.Order;
import com.ecommerce.ecommerce_kafka.model.OrderMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Sends Order events to the Kafka orders topic.
 *
 * KEY DESIGN DECISIONS:
 * ─────────────────────────────────────────────────────────
 * 1. PARTITION KEY = userId
 *    All orders from the same user go to the same partition.
 *    This guarantees ordering per user — important for fraud
 *    detection (need to see events in order per user).
 *
 * 2. ASYNC SEND (CompletableFuture)
 *    send() returns immediately. The callback fires when the
 *    broker acknowledges. This gives us high throughput without
 *    blocking the calling thread.
 *
 * 3. FAILURE HANDLING
 *    On failure after all retries → route to Dead Letter Queue.
 *    Ops team monitors DLQ and replays or investigates.
 *
 * 4. AVRO SERIALIZATION
 *    OrderMapper converts Order → OrderEvent (Avro).
 *    KafkaAvroSerializer sends the schema to Schema Registry
 *    on first send, then only sends the schema ID (4 bytes)
 *    with each message → very compact.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OrderProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final OrderMapper orderMapper;

    @Value("${kafka.topics.orders}")
    private String ordersTopic;

    @Value("${kafka.topics.dlq}")
    private String dlqTopic;

    // -------------------------------------------------------
    // SEND SINGLE ORDER
    // -------------------------------------------------------

    /**
     * Sends a single order event asynchronously.
     *
     * @param order the domain order to send
     * @return CompletableFuture that completes when broker acknowledges
     */
    public CompletableFuture<SendResult<String, Object>> sendOrder(Order order) {

        // Convert domain Order → Avro OrderEvent
        OrderEvent event = orderMapper.toAvro(order);

        // Build ProducerRecord with explicit partition key
        // Key = userId → same user's orders always go to same partition
        ProducerRecord<String, Object> record =
                new ProducerRecord<>(ordersTopic, order.getUserId(), event);

        // Add custom headers for tracing and debugging
        // These are visible in Kafka UI and useful for distributed tracing
        record.headers()
                .add("source-service", "order-service".getBytes())
                .add("schema-version", "1".getBytes())
                .add("sent-at", String.valueOf(System.currentTimeMillis()).getBytes());

        log.info("Sending order [{}] for user [{}] to topic [{}]",
                order.getOrderId(), order.getUserId(), ordersTopic);

        // Send asynchronously — returns immediately
        CompletableFuture<SendResult<String, Object>> future =
                kafkaTemplate.send(record);

        // Callback fires when broker acknowledges (or fails)
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                onSuccess(order, result.getRecordMetadata());
            } else {
                onFailure(order, ex);
            }
        });

        return future;
    }

    // -------------------------------------------------------
    // SEND BATCH OF ORDERS
    // -------------------------------------------------------

    /**
     * Sends multiple orders in one go.
     *
     * How batching works here:
     * → Each sendOrder() call fills the producer's internal buffer
     * → linger.ms=10 waits 10ms to pack as many records as possible
     * → Once batch.size=64KB is reached OR linger.ms expires,
     *   the entire batch is compressed and sent in one network request
     * → kafkaTemplate.flush() blocks until all pending sends complete
     */
    public void sendOrderBatch(List<Order> orders) {
        log.info("Sending batch of [{}] orders", orders.size());

        orders.forEach(this::sendOrder);

        // Wait for all async sends to complete before returning
        kafkaTemplate.flush();

        log.info("Batch of [{}] orders flushed successfully", orders.size());
    }

    // -------------------------------------------------------
    // SUCCESS CALLBACK
    // -------------------------------------------------------

    private void onSuccess(Order order, RecordMetadata metadata) {
        log.info("✅ Order [{}] delivered → topic={} partition={} offset={} timestamp={}",
                order.getOrderId(),
                metadata.topic(),
                metadata.partition(),
                metadata.offset(),
                metadata.timestamp());
    }

    // -------------------------------------------------------
    // FAILURE CALLBACK
    // -------------------------------------------------------

    /**
     * Called when send fails after all retries are exhausted.
     *
     * Retry budget = delivery.timeout.ms = 120 seconds
     * During those 120s Kafka retries automatically.
     * Only after 120s does this failure callback fire.
     *
     * Action: route the failed message to the Dead Letter Queue
     * so it isn't silently lost.
     */
    private void onFailure(Order order, Throwable ex) {
        log.error("❌ Failed to send order [{}] after all retries: {}",
                order.getOrderId(), ex.getMessage());

        sendToDlq(order, ex.getMessage());
    }

    // -------------------------------------------------------
    // DEAD LETTER QUEUE
    // -------------------------------------------------------

    /**
     * Routes a failed order to the DLQ with error metadata in headers.
     * Operations team monitors the DLQ topic to:
     * 1. Investigate why the message failed
     * 2. Replay it once the issue is resolved
     */
    private void sendToDlq(Order order, String errorReason) {
        try {
            OrderEvent event = orderMapper.toAvro(order);

            ProducerRecord<String, Object> dlqRecord =
                    new ProducerRecord<>(dlqTopic, order.getUserId(), event);

            // Add error context in headers
            dlqRecord.headers()
                    .add("error-reason",    errorReason.getBytes())
                    .add("original-topic",  ordersTopic.getBytes())
                    .add("failed-at",       String.valueOf(System.currentTimeMillis()).getBytes());

            kafkaTemplate.send(dlqRecord).whenComplete((result, ex) -> {
                if (ex != null) {
                    // DLQ also failed — this is critical, alert on-call
                    log.error("🚨 CRITICAL: DLQ send also failed for order [{}]! Message is lost!",
                            order.getOrderId());
                } else {
                    log.warn("⚠️ Order [{}] routed to DLQ for investigation",
                            order.getOrderId());
                }
            });

        } catch (Exception e) {
            log.error("🚨 Exception while sending to DLQ: {}", e.getMessage());
        }
    }
}
