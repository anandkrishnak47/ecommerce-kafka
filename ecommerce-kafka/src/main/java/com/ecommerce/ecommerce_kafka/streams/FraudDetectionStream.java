package com.ecommerce.ecommerce_kafka.streams;

import com.ecommerce.avro.OrderEvent;
import com.ecommerce.ecommerce_kafka.model.FraudAccumulator;
import com.ecommerce.ecommerce_kafka.model.FraudDetectionResult;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.WindowStore;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.Map;

/**
 * FRAUD DETECTION TOPOLOGY
 *
 * Data flow:
 * ─────────────────────────────────────────────────────────────
 *
 *  orders topic
 *      │
 *      ├─ filter: only PLACED orders (skip already flagged ones)
 *      │
 *      ├─ key is already userId (set by producer) ✓
 *      │
 *      ├─ groupByKey: group all orders per user
 *      │
 *      ├─ windowedBy: 10-minute tumbling window per user
 *      │
 *      ├─ aggregate: track order count + total amount per user
 *      │
 *      ├─ toStream: convert KTable → KStream
 *      │
 *      ├─ filter: only emit windows that are suspicious
 *      │
 *      └─ to: fraud-alerts topic
 *
 * WHY TUMBLING WINDOW FOR FRAUD?
 * ─────────────────────────────────────────────────────────────
 * Tumbling: |--10min--|--10min--|--10min--|
 * → Clean non-overlapping buckets
 * → Easy to explain to compliance team
 * → Low false-positive rate
 *
 * Alternative — Sliding window (more sensitive):
 * → Evaluates EVERY possible 10-minute range
 * → Catches fraud that spans two tumbling windows
 * → Higher compute cost
 */
@Slf4j
@Configuration
public class FraudDetectionStream {

    @Value("${kafka.topics.orders}")
    private String ordersTopic;

    @Value("${kafka.topics.fraud-alerts}")
    private String fraudAlertsTopic;

    @Value("${spring.kafka.properties.schema.registry.url}")
    private String schemaRegistryUrl;

    public static final String FRAUD_STORE = "fraud-detection-store";

    @Bean
    public KStream<String, OrderEvent> fraudDetectionTopology(
            StreamsBuilder builder) {

        // Configure Avro Serde
        SpecificAvroSerde<OrderEvent> orderEventSerde = new SpecificAvroSerde<>();
        orderEventSerde.configure(
                Map.of("schema.registry.url", schemaRegistryUrl),
                false
        );

        // -------------------------------------------------------
        // STEP A: Read orders stream
        // Key = userId (already set by producer — perfect for fraud)
        // -------------------------------------------------------
        KStream<String, OrderEvent> ordersStream = builder.stream(
                ordersTopic,
                Consumed.with(Serdes.String(), orderEventSerde)
        );

        // -------------------------------------------------------
        // STEP B: Filter — only look at new orders
        // Skip CANCELLED, FRAUD_SUSPECTED (already processed)
        // -------------------------------------------------------
        KStream<String, OrderEvent> newOrders = ordersStream
                .filter((userId, order) ->
                        order.getOrderStatus().toString().equals("PLACED")
                );

        // -------------------------------------------------------
        // STEP C: Group by userId + 10-minute tumbling window
        // Each user gets their own window with their own accumulator
        // -------------------------------------------------------
        KTable<Windowed<String>, FraudAccumulator> fraudWindows =
                newOrders
                        .groupByKey(Grouped.with(
                                Serdes.String(),
                                orderEventSerde
                        ))
                        .windowedBy(
                                TimeWindows.ofSizeWithNoGrace(
                                        Duration.ofMinutes(10)
                                )
                        )
                        .aggregate(
                                // Initializer
                                () -> new FraudAccumulator(),

                                // Aggregator: update running totals per user per window
                                (String userId,
                                 OrderEvent order,
                                 FraudAccumulator acc) -> {
                                    acc.setOrderCount(acc.getOrderCount() + 1);
                                    acc.setTotalAmount(
                                            acc.getTotalAmount()
                                                    + order.getTotalAmount()
                                    );
                                    acc.setLatestOrderId(
                                            order.getOrderId().toString()
                                    );
                                    acc.setUserId(userId);

                                    log.debug("Fraud check → user={} orders={} total={}",
                                            userId,
                                            acc.getOrderCount(),
                                            acc.getTotalAmount());
                                    return acc;
                                },

                                // Materialized state store
                                Materialized
                                        .<String, FraudAccumulator,
                                                WindowStore<Bytes, byte[]>>
                                                as(FRAUD_STORE)
                                        .withKeySerde(Serdes.String())
                                        .withValueSerde(new FraudAccumulatorSerde())
                        );

        // -------------------------------------------------------
        // STEP D: Convert to stream, filter suspicious windows,
        // build fraud alert and write to fraud-alerts topic
        // -------------------------------------------------------
        fraudWindows
                .toStream()

                // Only emit windows where fraud is detected
                .filter((windowedKey, acc) -> acc.isSuspicious())

                // Build the fraud alert
                .map((windowedKey, acc) -> {
                    FraudDetectionResult alert = new FraudDetectionResult(
                            windowedKey.key(),
                            acc.getLatestOrderId(),
                            acc.getOrderCount(),
                            acc.getTotalAmount(),
                            windowedKey.window().start(),
                            windowedKey.window().end(),
                            acc.buildReason(),
                            acc.getSeverity()
                    );

                    log.warn("🚨 FRAUD DETECTED → user={} severity={} reason={}",
                            alert.getUserId(),
                            alert.getSeverity(),
                            alert.getReason());

                    return KeyValue.pair(
                            windowedKey.key(),  // key = userId
                            alert.toJson()      // value = JSON alert
                    );
                })
                .to(fraudAlertsTopic,
                        Produced.with(Serdes.String(), Serdes.String()));

        log.info("🔍 Fraud detection stream topology built successfully");
        return ordersStream;
    }
}
