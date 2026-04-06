package com.ecommerce.ecommerce_kafka.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;

/**
 * Tracks per-user order activity within a time window.
 *
 * @JsonIgnoreProperties(ignoreUnknown = true)
 * → Tells Jackson to silently skip any fields in the JSON
 *   that don't map to a class field.
 *   Without this, computed methods like getSeverity() get
 *   serialized into JSON but can't be deserialized back
 *   because there's no matching field → crash.
 *
 * @JsonIgnore on computed methods
 * → Prevents Jackson from including getSeverity() and
 *   isSuspicious() in the serialized JSON entirely.
 *   These are derived values, not stored state.
 */
@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public class FraudAccumulator {

    private int orderCount;
    private double totalAmount;
    private String latestOrderId;
    private String userId;

    // No-arg constructor for Kafka Streams initializer
    public FraudAccumulator() {
        this.orderCount    = 0;
        this.totalAmount   = 0.0;
        this.latestOrderId = "";
        this.userId        = "";
    }

    // All-arg constructor for Jackson deserialization
    @JsonCreator
    public FraudAccumulator(
            @JsonProperty("orderCount")    int orderCount,
            @JsonProperty("totalAmount")   double totalAmount,
            @JsonProperty("latestOrderId") String latestOrderId,
            @JsonProperty("userId")        String userId) {
        this.orderCount    = orderCount;
        this.totalAmount   = totalAmount;
        this.latestOrderId = latestOrderId;
        this.userId        = userId;
    }

    /**
     * Computed — NOT stored in JSON.
     * @JsonIgnore prevents Jackson from serializing this as a field.
     */
    @JsonIgnore
    public FraudDetectionResult.FraudSeverity getSeverity() {
        if (orderCount > 5 || totalAmount > 1000.0) {
            return FraudDetectionResult.FraudSeverity.HIGH;
        } else if (orderCount > 3 || totalAmount > 500.0) {
            return FraudDetectionResult.FraudSeverity.MEDIUM;
        } else if (orderCount > 2 || totalAmount > 300.0) {
            return FraudDetectionResult.FraudSeverity.LOW;
        }
        return null;
    }

    /**
     * Computed — NOT stored in JSON.
     */
    @JsonIgnore
    public boolean isSuspicious() {
        return getSeverity() != null;
    }

    public String buildReason() {
        return String.format(
                "%d orders totaling $%.2f in 10-minute window",
                orderCount, totalAmount
        );
    }
}
