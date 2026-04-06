package com.ecommerce.ecommerce_kafka.streams;

import com.ecommerce.ecommerce_kafka.model.FraudAccumulator;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

/**
 * Custom Serde for FraudAccumulator.
 * Same pattern as AccumulatorSerde — uses Jackson JSON.
 */
@Slf4j
public class FraudAccumulatorSerde implements Serde<FraudAccumulator> {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public Serializer<FraudAccumulator> serializer() {
        return (topic, data) -> {
            if (data == null) return null;
            try {
                return MAPPER.writeValueAsBytes(data);
            } catch (Exception e) {
                log.error("Failed to serialize FraudAccumulator: {}",
                        e.getMessage());
                throw new RuntimeException(e);
            }
        };
    }

    @Override
    public Deserializer<FraudAccumulator> deserializer() {
        return (topic, bytes) -> {
            if (bytes == null) return null;
            try {
                return MAPPER.readValue(bytes, FraudAccumulator.class);
            } catch (Exception e) {
                log.error("Failed to deserialize FraudAccumulator: {}",
                        e.getMessage());
                throw new RuntimeException(e);
            }
        };
    }
}
