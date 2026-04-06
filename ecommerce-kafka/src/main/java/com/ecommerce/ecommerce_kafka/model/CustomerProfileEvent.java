package com.ecommerce.ecommerce_kafka.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Simple POJO for publishing customer profile events to Kafka.
 *
 * WHY NOT USE Kafka Connect Struct HERE?
 * → Struct is a Kafka Connect internal type — it only works
 *   within the Connect framework with Connect serializers.
 * → Our KafkaTemplate uses KafkaAvroSerializer which expects
 *   either Avro IndexedRecord or primitive types.
 * → For local dev simplicity we use a plain POJO serialized
 *   as JSON using Spring's StringSerializer.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class CustomerProfileEvent {

    private String customerId;
    private String email;
    private String name;
    private String segment;
    private double lifetimeValue;
    private long createdAt;
    private long updatedAt;
}
