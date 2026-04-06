package com.ecommerce.ecommerce_kafka.streams;

import com.ecommerce.avro.OrderEvent;
import com.ecommerce.ecommerce_kafka.model.OrderMetricsAccumulator;
import com.ecommerce.ecommerce_kafka.model.SalesMetrics;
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
import org.springframework.kafka.annotation.EnableKafkaStreams;

import java.time.Duration;
import java.util.Map;

/**
 * KAFKA STREAMS TOPOLOGY — Real-Time Sales Metrics
 *
 * Data flow:
 * ─────────────────────────────────────────────────────────────
 *
 *  orders topic
 *      │
 *      ├─ filter: only PLACED or CONFIRMED orders
 *      │
 *      ├─ rekey: userId → productId (for grouping by product)
 *      │
 *      ├─ groupByKey: group all orders for same product
 *      │
 *      ├─ windowedBy: 5-minute tumbling window
 *      │         |----5min----|----5min----|----5min----|
 *      │
 *      ├─ aggregate: running totals per product per window
 *      │         (state stored in local RocksDB)
 *      │
 *      ├─ toStream: convert KTable → KStream
 *      │
 *      └─ to: analytics topic (JSON)
 *
 * WINDOWING CONCEPTS:
 * ─────────────────────────────────────────────────────────────
 * Tumbling window: fixed size, no overlap
 *   |--5min--|--5min--|--5min--|
 *   Good for: hourly/daily reports, fixed-interval metrics
 *
 * Hopping window: fixed size, overlapping
 *   |--5min--|
 *      |--5min--|
 *         |--5min--|
 *   Good for: rolling averages, sliding metrics
 *
 * Session window: variable size based on activity gaps
 *   Good for: user session analysis
 *
 * We use TUMBLING for clean non-overlapping 5-minute buckets.
 *
 * STATE STORES:
 * ─────────────────────────────────────────────────────────────
 * Kafka Streams maintains a local RocksDB store per partition.
 * Each store is backed by a Kafka changelog topic (auto-created).
 * On restart → state is rebuilt from the changelog → fault tolerant.
 * We can also query the store directly via Interactive Queries.
 */
@Slf4j
@Configuration
@EnableKafkaStreams
public class SalesMetricsStream {

    @Value("${kafka.topics.orders}")
    private String ordersTopic;

    @Value("${kafka.topics.analytics}")
    private String analyticsTopic;

    @Value("${spring.kafka.properties.schema.registry.url}")
    private String schemaRegistryUrl;

    // Name for our RocksDB state store — used for interactive queries
    public static final String METRICS_STORE = "sales-metrics-store";

    @Bean
    public KStream<String, OrderEvent> salesMetricsTopology(
            StreamsBuilder builder) {

        // -------------------------------------------------------
        // STEP A: Configure Avro Serde for OrderEvent
        // -------------------------------------------------------
        SpecificAvroSerde<OrderEvent> orderEventSerde = new SpecificAvroSerde<>();
        orderEventSerde.configure(
                Map.of("schema.registry.url", schemaRegistryUrl),
                false  // false = value serde (not key serde)
        );

        // -------------------------------------------------------
        // STEP B: Read from orders topic
        // -------------------------------------------------------
        KStream<String, OrderEvent> ordersStream = builder.stream(
                ordersTopic,
                Consumed.with(Serdes.String(), orderEventSerde)
        );

        log.info("📊 Sales metrics stream topology starting...");

        // -------------------------------------------------------
        // STEP C: Filter — only process valid order statuses
        // Skip CANCELLED and FRAUD_SUSPECTED orders
        // -------------------------------------------------------
        KStream<String, OrderEvent> validOrders = ordersStream
                .filter((userId, order) -> {
                    String status = order.getOrderStatus().toString();
                    boolean isValid = status.equals("PLACED")
                            || status.equals("CONFIRMED");
                    if (!isValid) {
                        log.debug("Skipping order [{}] with status [{}]",
                                order.getOrderId(), status);
                    }
                    return isValid;
                });

        // -------------------------------------------------------
        // STEP D: Rekey by productId
        // Original key = userId (set by producer for ordering)
        // We need key = productId for grouping by product
        //
        // NOTE: rekeying triggers an internal repartition topic
        // Streams automatically creates: ecommerce-streams-app-KTABLE-repartition
        // -------------------------------------------------------
        KStream<String, OrderEvent> keyedByProduct = validOrders
                .selectKey((userId, order) -> {
                    String productId = order.getProductId().toString();
                    log.debug("Rekeying order [{}] from userId [{}] to productId [{}]",
                            order.getOrderId(), userId, productId);
                    return productId;
                });

        // -------------------------------------------------------
        // STEP E: Group by productId and apply 5-minute tumbling window
        // -------------------------------------------------------
        KTable<Windowed<String>, OrderMetricsAccumulator> windowedMetrics =
                keyedByProduct
                        .groupByKey(Grouped.with(Serdes.String(), orderEventSerde))
                        .windowedBy(
                                // Tumbling window: 5 minutes, no grace period for local dev
                                // In production add grace period for late events:
                                // TimeWindows.ofSizeAndGrace(Duration.ofMinutes(5), Duration.ofSeconds(30))
                                TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(5))
                        )
                        .aggregate(
                                // Initializer: empty accumulator when window starts
                                () -> new OrderMetricsAccumulator(),

                                // Aggregator: called for each new order in window
// Explicit types on lambda parameters resolves IntelliJ
// type inference issue with Kafka Streams generics
                                (String productIdKey, OrderEvent orderEvent, OrderMetricsAccumulator acc) -> {
                                    acc.setOrderCount(acc.getOrderCount() + 1);
                                    acc.setTotalRevenue(acc.getTotalRevenue() + orderEvent.getTotalAmount());
                                    acc.setTotalUnits(acc.getTotalUnits() + orderEvent.getQuantity());
                                    log.debug("Window aggregate → product={} count={} revenue={}",
                                            productIdKey,
                                            acc.getOrderCount(),
                                            acc.getTotalRevenue());
                                    return acc;
                                },

                                // Materialized: fully explicit generic types to help compiler resolve as()
                                Materialized.<String, OrderMetricsAccumulator, WindowStore<Bytes, byte[]>>
                                                as(METRICS_STORE)
                                        .withKeySerde(Serdes.String())
                                        .withValueSerde(new AccumulatorSerde())
                        );

        // -------------------------------------------------------
        // STEP F: Convert windowed KTable → KStream and write to analytics topic
        // -------------------------------------------------------
        windowedMetrics
                .toStream()
                .map((windowedKey, accumulator) -> {
                    // Build the final SalesMetrics output
                    SalesMetrics metrics = new SalesMetrics(
                            windowedKey.key(),
                            accumulator.getOrderCount(),
                            accumulator.getTotalRevenue(),
                            accumulator.getTotalUnits(),
                            windowedKey.window().start(),
                            windowedKey.window().end()
                    );

                    log.info("📊 Window result → product={} orders={} revenue={} units={}",
                            metrics.getProductId(),
                            metrics.getOrderCount(),
                            metrics.getTotalRevenue(),
                            metrics.getTotalUnits());

                    return KeyValue.pair(
                            windowedKey.key(),  // key = productId
                            metrics.toJson()    // value = JSON string
                    );
                })
                .to(analyticsTopic,
                        Produced.with(Serdes.String(), Serdes.String()));

        log.info("📊 Sales metrics stream topology built successfully");
        return ordersStream;
    }
}
