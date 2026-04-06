package com.ecommerce.ecommerce_kafka.streams;

import com.ecommerce.ecommerce_kafka.model.OrderMetricsAccumulator;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

/**
 * Custom Serde for OrderMetricsAccumulator.
 *
 * Kafka Streams stores intermediate aggregation state in a local
 * RocksDB state store. To persist that state, Streams needs to
 * serialize and deserialize our accumulator object.
 *
 * This Serde uses Jackson JSON as the serialization format.
 * Avro would be more efficient in production but JSON is simpler here.
 */
@Slf4j
public class AccumulatorSerde implements Serde<OrderMetricsAccumulator> {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public Serializer<OrderMetricsAccumulator> serializer() {
        return (topic, accumulator) -> {
            if (accumulator == null) return null;
            try {
                return MAPPER.writeValueAsBytes(accumulator);
            } catch (Exception e) {
                log.error("Failed to serialize accumulator: {}", e.getMessage());
                throw new RuntimeException(e);
            }
        };
    }

    @Override
    public Deserializer<OrderMetricsAccumulator> deserializer() {
        return (topic, bytes) -> {
            if (bytes == null) return null;
            try {
                return MAPPER.readValue(bytes, OrderMetricsAccumulator.class);
            } catch (Exception e) {
                log.error("Failed to deserialize accumulator: {}", e.getMessage());
                throw new RuntimeException(e);
            }
        };
    }
}
