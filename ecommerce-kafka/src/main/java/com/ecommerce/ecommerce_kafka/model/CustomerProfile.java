package com.ecommerce.ecommerce_kafka.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * JPA entity representing a customer profile.
 *
 * This is the SINK — the destination where Kafka Connect
 * writes customer data pulled from the CRM source.
 *
 * Flow:
 *   CRM System
 *      ↓ (CrmSourceConnector polls every 60s)
 *   customer-profiles topic
 *      ↓ (CustomerSinkConnector consumes)
 *   H2 Database (this table)
 */
@Data
@Entity
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Table(name = "customer_profiles")
public class CustomerProfile {

    @Id
    private String customerId;

    @Column(nullable = false)
    private String email;

    @Column(nullable = false)
    private String name;

    private String segment;       // e.g. PREMIUM, STANDARD, NEW

    private double lifetimeValue; // total $ spent

    private Instant createdAt;
    private Instant updatedAt;

    @Column(name = "sync_status")
    private String syncStatus;    // SYNCED, PENDING, FAILED
}
