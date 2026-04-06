package com.ecommerce.ecommerce_kafka.controller;

import com.ecommerce.ecommerce_kafka.model.CustomerProfile;
import com.ecommerce.ecommerce_kafka.model.CustomerProfileEvent;
import com.ecommerce.ecommerce_kafka.service.CustomerProfileRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * REST API to manually trigger CRM sync and inspect
 * the database sink results.
 */
@Slf4j
@RestController
@RequestMapping("/api/connect")
@RequiredArgsConstructor
public class ConnectController {

    // Use the String template — not the Avro one
    private final KafkaTemplate<String, String> stringKafkaTemplate;
    private final CustomerProfileRepository repository;
    private final ObjectMapper objectMapper;

    /**
     * POST /api/connect/sync
     * Publishes customer records as JSON strings to customer-profiles topic.
     */
    @PostMapping("/sync")
    public ResponseEntity<Map<String, Object>> triggerSync() {
        log.info("🔄 Manual CRM sync triggered");

        long now = Instant.now().toEpochMilli();

        List<CustomerProfileEvent> customers = List.of(
                CustomerProfileEvent.builder()
                        .customerId("cust-001")
                        .email("alice@example.com")
                        .name("Alice Smith")
                        .segment("PREMIUM")
                        .lifetimeValue(1500.00)
                        .createdAt(now - 86400000L)
                        .updatedAt(now)
                        .build(),
                CustomerProfileEvent.builder()
                        .customerId("cust-002")
                        .email("bob@example.com")
                        .name("Bob Jones")
                        .segment("STANDARD")
                        .lifetimeValue(300.00)
                        .createdAt(now - 86400000L)
                        .updatedAt(now)
                        .build(),
                CustomerProfileEvent.builder()
                        .customerId("cust-003")
                        .email("carol@example.com")
                        .name("Carol White")
                        .segment("PREMIUM")
                        .lifetimeValue(2200.00)
                        .createdAt(now - 86400000L)
                        .updatedAt(now)
                        .build()
        );

        int published = 0;
        for (CustomerProfileEvent customer : customers) {
            try {
                // Serialize POJO to JSON string
                String json = objectMapper.writeValueAsString(customer);

                stringKafkaTemplate.send(
                        "customer-profiles",
                        customer.getCustomerId(),
                        json
                );
                published++;
                log.info("📤 Published customer [{}] to customer-profiles topic",
                        customer.getCustomerId());

            } catch (Exception e) {
                log.error("Failed to publish customer [{}]: {}",
                        customer.getCustomerId(), e.getMessage());
            }
        }

        stringKafkaTemplate.flush();

        return ResponseEntity.ok(Map.of(
                "status", "SUCCESS",
                "customersPublished", published,
                "message", "CRM sync triggered — check /api/connect/customers"
        ));
    }

    /**
     * GET /api/connect/customers
     * Returns all customers synced to H2 database.
     */
    @GetMapping("/customers")
    public ResponseEntity<List<CustomerProfile>> getCustomers() {
        List<CustomerProfile> customers = repository.findAll();
        log.info("📋 Returning {} customers from database", customers.size());
        return ResponseEntity.ok(customers);
    }

    /**
     * GET /api/connect/customers/segment/{segment}
     */
    @GetMapping("/customers/segment/{segment}")
    public ResponseEntity<List<CustomerProfile>> getBySegment(
            @PathVariable String segment) {
        return ResponseEntity.ok(
                repository.findBySegment(segment.toUpperCase())
        );
    }
}
