package com.ecommerce.ecommerce_kafka.consumer;

import com.ecommerce.avro.OrderEvent;
import com.ecommerce.ecommerce_kafka.model.Order;
import com.ecommerce.ecommerce_kafka.model.OrderMapper;
import com.ecommerce.ecommerce_kafka.service.InventoryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Consumes order events from the Kafka orders topic.
 *
 * KEY DESIGN DECISIONS:
 * ─────────────────────────────────────────────────────────────
 * 1. MANUAL OFFSET COMMIT (AckMode.MANUAL_IMMEDIATE)
 *    We call ack.acknowledge() ONLY after successful processing.
 *    If the app crashes before ack → message is reprocessed.
 *    If auto-commit was on → offset commits before processing
 *    completes → message lost on crash.
 *
 * 2. CONSUMERSEEKAWARE (Rebalance Handling)
 *    When consumers join/leave the group, Kafka triggers a
 *    rebalance and redistributes partitions.
 *    onPartitionsAssigned() fires after each rebalance so we
 *    can log which partitions we own and optionally seek to
 *    a specific offset (e.g. for replay).
 *
 * 3. CONCURRENCY = 3
 *    3 consumer threads, one per partition.
 *    Each thread processes its partition independently.
 *    Set in KafkaConsumerConfig → kafkaListenerContainerFactory.
 *
 * 4. ERROR HANDLING
 *    Retryable errors   → DefaultErrorHandler retries 3 times
 *    Unretryable errors → straight to Dead Letter Queue
 *    Both configured in KafkaConsumerConfig.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OrderConsumer implements ConsumerSeekAware {

    private final InventoryService inventoryService;
    private final OrderMapper orderMapper;

    // -------------------------------------------------------
    // SINGLE RECORD CONSUMER
    // -------------------------------------------------------

    /**
     * Processes one order at a time.
     *
     * @param record  the raw Kafka record (includes topic, partition, offset, headers)
     * @param ack     acknowledgment handle — call ack.acknowledge() to commit offset
     */
    @KafkaListener(
            topics = "${kafka.topics.orders}",
            groupId = "ecommerce-order-processor",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void processOrder(ConsumerRecord<String, OrderEvent> record,
                             Acknowledgment ack) {

        OrderEvent event = record.value();

        log.info("📥 Received order [{}] from partition={} offset={} key={}",
                event.getOrderId(),
                record.partition(),
                record.offset(),
                record.key());

        try {
            // Step 1: Validate the incoming event
            validateOrder(event);

            // Step 2: Convert Avro event → domain Order
            Order order = orderMapper.toDomain(event);

            // Step 3: Reserve inventory stock
            inventoryService.reserveStock(
                    order.getProductId(),
                    order.getQuantity()
            );

            // Step 4: Trigger downstream processing
            triggerDownstream(order);

            // Step 5: Commit offset ONLY after all steps succeed
            // This is the critical line — without this the message
            // will be reprocessed on next poll
            ack.acknowledge();

            log.info("✅ Order [{}] processed successfully — offset committed",
                    event.getOrderId());

        } catch (IllegalArgumentException e) {
            // Bad data that slipped past API validation
            // Don't retry — just log and commit to move past this message
            // The message is already in Kafka so we can't un-send it,
            // but we mark it as processed so it doesn't block the partition
            log.error("❌ Invalid order data [{}]: {} — skipping message",
                    event.getOrderId(), e.getMessage());
            ack.acknowledge();
            // Do NOT rethrow — we handled it deliberately

        } catch (Exception e) {
            // Transient error (DB down, network blip etc.)
            // DO NOT acknowledge — let DefaultErrorHandler retry
            log.error("⚠️ Transient error processing order [{}]: {} — will retry",
                    event.getOrderId(), e.getMessage());
            throw e; // rethrow triggers retry with FixedBackOff(2s, 3 retries)
        }
    }

    // -------------------------------------------------------
    // BATCH CONSUMER (separate consumer group)
    // -------------------------------------------------------

    /**
     * Processes up to 500 records per batch (max.poll.records=500).
     *
     * Why batch processing?
     * → One inventory DB call for all products in the batch
     *   instead of N individual calls → much more efficient.
     * → One ack commits all offsets in the batch at once.
     *
     * Uses a different group-id so it runs independently
     * from the single-record consumer above.
     */
    @KafkaListener(
            topics = "${kafka.topics.orders}",
            groupId = "ecommerce-batch-processor",
            containerFactory = "batchKafkaListenerContainerFactory",
            batch = "true"
    )
    public void processBatch(List<ConsumerRecord<String, OrderEvent>> records,
                             Acknowledgment ack) {

        log.info("📥 Received batch of [{}] orders", records.size());

        try {
            // Aggregate stock updates across the entire batch
            // e.g. if 3 orders all want prod-456, combine into one update
            Map<String, Integer> stockUpdates = new HashMap<>();

            for (ConsumerRecord<String, OrderEvent> record : records) {
                OrderEvent event = record.value();
                stockUpdates.merge(
                        event.getProductId().toString(),
                        event.getQuantity(),
                        Integer::sum   // sum quantities for same product
                );
            }

            // One batch DB call instead of N individual calls
            inventoryService.batchReserveStock(stockUpdates);

            // Commit all offsets in the batch at once
            ack.acknowledge();

            log.info("✅ Batch of [{}] orders processed — offsets committed",
                    records.size());

        } catch (Exception e) {
            log.error("❌ Batch processing failed: {}", e.getMessage());
            throw e;
        }
    }

    // -------------------------------------------------------
    // REBALANCE CALLBACKS (ConsumerSeekAware)
    // -------------------------------------------------------

    /**
     * Called AFTER partitions are assigned to this consumer.
     * Fires on startup and after every rebalance.
     *
     * Use cases:
     * → Log which partitions this instance owns (observability)
     * → Seek to specific offset for replay scenarios
     * → Initialize per-partition state (e.g. fraud detection windows)
     */
    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> assignments,
                                     ConsumerSeekCallback callback) {
        log.info("🔀 Partitions assigned to this consumer instance:");
        assignments.forEach((partition, offset) ->
                log.info("   → topic={} partition={} starting-offset={}",
                        partition.topic(),
                        partition.partition(),
                        offset)
        );

        // EXAMPLE: Replay from beginning (uncomment to use)
        // assignments.forEach((tp, offset) ->
        //     callback.seekToBeginning(tp.topic(), tp.partition()));

        // EXAMPLE: Seek to specific offset (uncomment to use)
        // callback.seek("orders", 0, 100L); // partition 0, offset 100
    }

    /**
     * Called BEFORE partitions are revoked (rebalance starting).
     * Use this to flush any in-progress work before losing partitions.
     */
    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        log.warn("🔀 Partitions being revoked (rebalance starting): {}",
                partitions);
        // In production: flush any buffered state here
    }

    /**
     * Called when partitions are assigned for the first time
     * (different from onPartitionsAssigned which fires every rebalance).
     */
    @Override
    public void onIdleContainer(Map<TopicPartition, Long> assignments,
                                ConsumerSeekCallback callback) {
        log.debug("Consumer is idle — no new messages in assigned partitions");
    }

    // -------------------------------------------------------
    // HELPERS
    // -------------------------------------------------------

    private void validateOrder(OrderEvent event) {
        if (event.getOrderId() == null || event.getOrderId().toString().isBlank()) {
            throw new IllegalArgumentException("orderId cannot be blank");
        }
        if (event.getTotalAmount() <= 0) {
            throw new IllegalArgumentException(
                    "totalAmount must be positive, got: " + event.getTotalAmount());
        }
        if (event.getQuantity() <= 0) {
            throw new IllegalArgumentException(
                    "quantity must be positive, got: " + event.getQuantity());
        }
    }

    private void triggerDownstream(Order order) {
        // In production these would publish events to their own topics:
        // → recommendations topic (personalization engine)
        // → analytics topic (business metrics)
        // → notifications topic (email/SMS to customer)
        log.info("🔔 Downstream processing triggered for order [{}] user=[{}]",
                order.getOrderId(), order.getUserId());
    }
}
