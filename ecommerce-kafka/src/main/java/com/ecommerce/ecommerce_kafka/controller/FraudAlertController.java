package com.ecommerce.ecommerce_kafka.controller;

import com.ecommerce.ecommerce_kafka.model.FraudAccumulator;
import com.ecommerce.ecommerce_kafka.streams.FraudDetectionStream;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * REST API to query live fraud detection state.
 * Useful for the fraud ops team to check
 * suspicious users in real time.
 */
@Slf4j
@RestController
@RequestMapping("/api/fraud")
@RequiredArgsConstructor
public class FraudAlertController {

    private final StreamsBuilderFactoryBean streamsBuilderFactoryBean;

    /**
     * GET /api/fraud/check/{userId}
     * Returns current fraud window data for a specific user.
     * Fraud ops can call this to investigate a user in real time.
     */
    @GetMapping("/check/{userId}")
    public ResponseEntity<Map<String, Object>> checkUser(
            @PathVariable String userId) {

        try {
            KafkaStreams kafkaStreams =
                    streamsBuilderFactoryBean.getKafkaStreams();

            ReadOnlyWindowStore<String, FraudAccumulator> store =
                    kafkaStreams.store(
                            StoreQueryParameters.fromNameAndType(
                                    FraudDetectionStream.FRAUD_STORE,
                                    QueryableStoreTypes.windowStore()
                            )
                    );

            Instant now         = Instant.now();
            Instant oneHourAgo  = now.minusSeconds(3600);

            WindowStoreIterator<FraudAccumulator> iterator =
                    store.fetch(userId, oneHourAgo, now);

            List<Map<String, Object>> windows = new ArrayList<>();
            while (iterator.hasNext()) {
                KeyValue<Long, FraudAccumulator> entry = iterator.next();
                FraudAccumulator acc = entry.value;

                Map<String, Object> window = new HashMap<>();
                window.put("windowStart",  entry.key);
                window.put("orderCount",   acc.getOrderCount());
                window.put("totalAmount",  acc.getTotalAmount());
                window.put("isSuspicious", acc.isSuspicious());
                window.put("severity",
                        acc.getSeverity() != null
                                ? acc.getSeverity().toString()
                                : "NONE");
                window.put("reason", acc.buildReason());
                windows.add(window);
            }
            iterator.close();

            Map<String, Object> response = new HashMap<>();
            response.put("userId",  userId);
            response.put("windows", windows);
            response.put("totalWindowsChecked", windows.size());
            response.put("hasSuspiciousActivity",
                    windows.stream().anyMatch(
                            w -> (boolean) w.get("isSuspicious")
                    ));

            return ResponseEntity.ok(response);

        } catch (Exception e) {
            log.error("Error checking fraud for user [{}]: {}",
                    userId, e.getMessage());
            return ResponseEntity.internalServerError()
                    .body(Map.of("error", e.getMessage()));
        }
    }

    /**
     * GET /api/fraud/alerts
     * Returns all currently suspicious users across all windows.
     */
    @GetMapping("/alerts")
    public ResponseEntity<List<Map<String, Object>>> getAllAlerts() {

        try {
            KafkaStreams kafkaStreams =
                    streamsBuilderFactoryBean.getKafkaStreams();

            ReadOnlyWindowStore<String, FraudAccumulator> store =
                    kafkaStreams.store(
                            StoreQueryParameters.fromNameAndType(
                                    FraudDetectionStream.FRAUD_STORE,
                                    QueryableStoreTypes.windowStore()
                            )
                    );

            Instant now        = Instant.now();
            Instant oneHourAgo = now.minusSeconds(3600);

            KeyValueIterator<Windowed<String>, FraudAccumulator> iterator =
                    store.fetchAll(oneHourAgo, now);

            List<Map<String, Object>> alerts = new ArrayList<>();
            while (iterator.hasNext()) {
                KeyValue<Windowed<String>, FraudAccumulator> entry =
                        iterator.next();
                FraudAccumulator acc = entry.value;

                // Only include suspicious windows
                if (acc.isSuspicious()) {
                    Map<String, Object> alert = new HashMap<>();
                    alert.put("userId",      entry.key.key());
                    alert.put("windowStart", entry.key.window().start());
                    alert.put("windowEnd",   entry.key.window().end());
                    alert.put("orderCount",  acc.getOrderCount());
                    alert.put("totalAmount", acc.getTotalAmount());
                    alert.put("severity",    acc.getSeverity().toString());
                    alert.put("reason",      acc.buildReason());
                    alerts.add(alert);
                }
            }
            iterator.close();

            log.info("🔍 Fraud alerts query returned {} suspicious windows",
                    alerts.size());
            return ResponseEntity.ok(alerts);

        } catch (Exception e) {
            log.error("Error fetching fraud alerts: {}", e.getMessage());
            return ResponseEntity.internalServerError()
                    .body(List.of(Map.of("error", e.getMessage())));
        }
    }
}
