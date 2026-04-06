package com.ecommerce.ecommerce_kafka.service;

import com.ecommerce.ecommerce_kafka.model.CustomerProfile;
import com.ecommerce.ecommerce_kafka.model.CustomerProfileEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

import java.time.Instant;

/**
 * KAFKA CONNECT SINK SIMULATION
 *
 * In production you would deploy a Kafka Connect JDBC Sink
 * connector via REST API — no code needed:
 *
 * POST http://connect:8083/connectors
 * {
 *   "name": "jdbc-sink-connector",
 *   "config": {
 *     "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
 *     "connection.url": "jdbc:postgresql://db:5432/ecommerce",
 *     "topics": "customer-profiles",
 *     "auto.create": "true",
 *     "insert.mode": "upsert",
 *     "pk.mode": "record_key",
 *     "pk.fields": "customerId"
 *   }
 * }
 *
 * For local dev we simulate this with a @KafkaListener
 * that writes to H2 using Spring Data JPA.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class CustomerSinkService {

    private final CustomerProfileRepository repository;
    private final ObjectMapper objectMapper;

    /**
     * Consumes JSON customer records from customer-profiles topic
     * and upserts them into H2 database.
     *
     * Uses stringKafkaListenerContainerFactory because
     * customer-profiles topic contains JSON strings, not Avro.
     */
    @KafkaListener(
            topics = "customer-profiles",
            groupId = "customer-sink-group",
            containerFactory = "stringKafkaListenerContainerFactory"
    )
    public void sinkCustomer(ConsumerRecord<String, String> record,
                             Acknowledgment ack) {
        try {
            String customerId = record.key();
            log.info("📥 Sinking customer [{}] to database", customerId);

            // Deserialize JSON string → CustomerProfileEvent
            CustomerProfileEvent event = objectMapper.readValue(
                    record.value(), CustomerProfileEvent.class);

            // Build JPA entity
            CustomerProfile profile = CustomerProfile.builder()
                    .customerId(event.getCustomerId())
                    .email(event.getEmail())
                    .name(event.getName())
                    .segment(event.getSegment())
                    .lifetimeValue(event.getLifetimeValue())
                    .createdAt(Instant.ofEpochMilli(event.getCreatedAt()))
                    .updatedAt(Instant.ofEpochMilli(event.getUpdatedAt()))
                    .syncStatus("SYNCED")
                    .build();

            // INSERT or UPDATE
            repository.save(profile);

            ack.acknowledge();

            log.info("✅ Customer [{}] ({}) synced to database",
                    customerId, profile.getName());

        } catch (Exception e) {
            log.error("❌ Failed to sink customer [{}]: {}",
                    record.key(), e.getMessage());
            throw new RuntimeException(e);
        }
    }
}
