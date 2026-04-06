package com.ecommerce.ecommerce_kafka.controller;


import com.ecommerce.ecommerce_kafka.model.OrderMetricsAccumulator;
import com.ecommerce.ecommerce_kafka.streams.SalesMetricsStream;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.*;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Slf4j
@RestController
@RequestMapping("/api/metrics")
@RequiredArgsConstructor
public class MetricsController {

    private final StreamsBuilderFactoryBean streamsBuilderFactoryBean;

    /**
     * GET /api/metrics/sales/{productId}
     * Returns live running metrics for a specific product
     * across all windows in the last hour.
     */
    @GetMapping("/sales/{productId}")
    public ResponseEntity<Map<String, Object>> getProductMetrics(
            @PathVariable String productId) {

        try {
            KafkaStreams kafkaStreams =
                    streamsBuilderFactoryBean.getKafkaStreams();

            // Query the named state store
            ReadOnlyWindowStore<String, OrderMetricsAccumulator> store =
                    kafkaStreams.store(
                            StoreQueryParameters.fromNameAndType(
                                    SalesMetricsStream.METRICS_STORE,
                                    QueryableStoreTypes.windowStore()
                            )
                    );

            // Use Instant instead of long for the time range
            Instant now         = Instant.now();
            Instant oneHourAgo  = now.minusSeconds(3600);

            // fetch() returns all windows for this key in the time range
            WindowStoreIterator<OrderMetricsAccumulator> iterator =
                    store.fetch(productId, oneHourAgo, now);

            List<Map<String, Object>> windows = new ArrayList<>();
            while (iterator.hasNext()) {
                KeyValue<Long, OrderMetricsAccumulator> entry = iterator.next();
                Map<String, Object> window = new HashMap<>();
                window.put("windowStart",   entry.key);
                window.put("orderCount",    entry.value.getOrderCount());
                window.put("totalRevenue",  entry.value.getTotalRevenue());
                window.put("totalUnits",    entry.value.getTotalUnits());
                windows.add(window);
            }
            iterator.close();

            Map<String, Object> response = new HashMap<>();
            response.put("productId", productId);
            response.put("windows",   windows);
            return ResponseEntity.ok(response);

        } catch (Exception e) {
            log.error("Error querying state store for [{}]: {}",
                    productId, e.getMessage());
            return ResponseEntity.internalServerError()
                    .body(Map.of("error", e.getMessage()));
        }
    }

    /**
     * GET /api/metrics/sales
     * Returns live metrics for ALL products in the last hour.
     */
    @GetMapping("/sales")
    public ResponseEntity<List<Map<String, Object>>> getAllMetrics() {

        try {
            KafkaStreams kafkaStreams =
                    streamsBuilderFactoryBean.getKafkaStreams();

            ReadOnlyWindowStore<String, OrderMetricsAccumulator> store =
                    kafkaStreams.store(
                            StoreQueryParameters.fromNameAndType(
                                    SalesMetricsStream.METRICS_STORE,
                                    QueryableStoreTypes.windowStore()
                            )
                    );

            // Use Instant for time range
            Instant now        = Instant.now();
            Instant oneHourAgo = now.minusSeconds(3600);

            // fetchAll() iterates over all keys and all windows
            KeyValueIterator<Windowed<String>, OrderMetricsAccumulator> iterator =
                    store.fetchAll(oneHourAgo, now);

            List<Map<String, Object>> results = new ArrayList<>();
            while (iterator.hasNext()) {
                KeyValue<Windowed<String>, OrderMetricsAccumulator> entry =
                        iterator.next();

                Map<String, Object> item = new HashMap<>();
                item.put("productId",    entry.key.key());
                item.put("windowStart",  entry.key.window().start());
                item.put("windowEnd",    entry.key.window().end());
                item.put("orderCount",   entry.value.getOrderCount());
                item.put("totalRevenue", entry.value.getTotalRevenue());
                item.put("totalUnits",   entry.value.getTotalUnits());
                results.add(item);
            }
            iterator.close();

            return ResponseEntity.ok(results);

        } catch (Exception e) {
            log.error("Error querying all metrics: {}", e.getMessage());
            return ResponseEntity.internalServerError()
                    .body(List.of(Map.of("error", e.getMessage())));
        }
    }
}
