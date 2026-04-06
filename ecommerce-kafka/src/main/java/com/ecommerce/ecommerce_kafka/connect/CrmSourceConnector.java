package com.ecommerce.ecommerce_kafka.connect;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;

import java.time.Instant;
import java.util.*;

/**
 * KAFKA CONNECT SOURCE CONNECTOR — CRM Integration
 *
 * Simulates polling a CRM REST API every 30 seconds
 * and publishing customer records to the
 * customer-profiles Kafka topic.
 *
 * In production this would:
 * → HTTP GET https://crm.internal/api/customers?updated_since={lastOffset}
 * → Parse JSON response
 * → Publish each customer as a SourceRecord
 *
 * Kafka Connect handles:
 * → Storing offsets (which customers have been synced)
 * → Distributing tasks across Connect workers
 * → Restarting failed tasks automatically
 * → Schema Registry integration
 */
@Slf4j
public class CrmSourceConnector extends SourceConnector {

    public static final String TOPIC_CONFIG         = "topic";
    public static final String POLL_INTERVAL_CONFIG = "poll.interval.ms";

    private Map<String, String> config;

    @Override
    public void start(Map<String, String> props) {
        this.config = props;
        log.info("CrmSourceConnector started with config: {}", props);
    }

    @Override
    public Class<? extends org.apache.kafka.connect.connector.Task> taskClass() {
        return CrmSourceTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        return Collections.singletonList(config);
    }

    @Override
    public void stop() {
        log.info("CrmSourceConnector stopped");
    }

    @Override
    public ConfigDef config() {
        return new ConfigDef()
                .define(TOPIC_CONFIG,
                        ConfigDef.Type.STRING,
                        "customer-profiles",
                        ConfigDef.Importance.HIGH,
                        "Kafka topic to publish customer records to")
                .define(POLL_INTERVAL_CONFIG,
                        ConfigDef.Type.LONG,
                        30000L,
                        ConfigDef.Importance.MEDIUM,
                        "How often to poll CRM in milliseconds");
    }

    @Override
    public String version() {
        return "1.0.0";
    }
}


/**
 * The actual task that does the polling work.
 * Kafka Connect can run multiple tasks in parallel
 * (e.g. one task per CRM region or customer segment).
 */
@Slf4j
class CrmSourceTask extends SourceTask {

    // Schema for customer records published to Kafka
    private static final Schema CUSTOMER_SCHEMA = SchemaBuilder.struct()
            .name("CustomerProfile")
            .version(1)
            .field("customerId",     Schema.STRING_SCHEMA)
            .field("email",          Schema.STRING_SCHEMA)
            .field("name",           Schema.STRING_SCHEMA)
            .field("segment",        Schema.OPTIONAL_STRING_SCHEMA)
            .field("lifetimeValue",  Schema.FLOAT64_SCHEMA)
            .field("createdAt",      Schema.INT64_SCHEMA)
            .field("updatedAt",      Schema.INT64_SCHEMA)
            .build();

    private String topic;
    private long pollIntervalMs;
    private long lastPollTime  = 0;
    private long lastOffset    = 0; // tracks last synced timestamp

    // Simulated CRM data — in production this comes from REST API
    private final List<Map<String, Object>> crmData = buildSampleCrmData();

    @Override
    public void start(Map<String, String> props) {
        topic          = props.getOrDefault(
                CrmSourceConnector.TOPIC_CONFIG, "customer-profiles");
        pollIntervalMs = Long.parseLong(props.getOrDefault(
                CrmSourceConnector.POLL_INTERVAL_CONFIG, "30000"));

        // Restore last offset from Connect's offset store
        // This survives task restarts — we won't re-sync old customers
        Map<String, Object> storedOffset = context.offsetStorageReader()
                .offset(Collections.singletonMap("crm-partition", "default"));

        if (storedOffset != null && storedOffset.containsKey("last_offset")) {
            lastOffset = (Long) storedOffset.get("last_offset");
            log.info("Restored CRM sync offset: {}", lastOffset);
        }

        log.info("CrmSourceTask started → topic={} pollInterval={}ms",
                topic, pollIntervalMs);
    }

    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        // Throttle polling to configured interval
        long now = System.currentTimeMillis();
        if (now - lastPollTime < pollIntervalMs) {
            Thread.sleep(Math.min(
                    pollIntervalMs - (now - lastPollTime), 1000L));
            return Collections.emptyList();
        }
        lastPollTime = System.currentTimeMillis();

        log.info("🔄 Polling CRM for customers updated since offset={}",
                lastOffset);

        List<SourceRecord> records = new ArrayList<>();

        // Filter only customers updated since last sync
        for (Map<String, Object> customer : crmData) {
            long updatedAt = (Long) customer.get("updatedAt");
            if (updatedAt <= lastOffset) continue;

            String customerId = (String) customer.get("customerId");

            // Build the Struct value using our schema
            Struct value = new Struct(CUSTOMER_SCHEMA)
                    .put("customerId",    customerId)
                    .put("email",         (String) customer.get("email"))
                    .put("name",          (String) customer.get("name"))
                    .put("segment",       (String) customer.get("segment"))
                    .put("lifetimeValue", (Double) customer.get("lifetimeValue"))
                    .put("createdAt",     (Long)   customer.get("createdAt"))
                    .put("updatedAt",     updatedAt);

            // Source partition + offset for Connect to track progress
            Map<String, String> sourcePartition =
                    Collections.singletonMap("crm-partition", "default");
            Map<String, Long> sourceOffset =
                    Collections.singletonMap("last_offset", updatedAt);

            records.add(new SourceRecord(
                    sourcePartition,
                    sourceOffset,
                    topic,
                    null,                   // partition — let Kafka decide
                    Schema.STRING_SCHEMA,
                    customerId,             // key = customerId
                    CUSTOMER_SCHEMA,
                    value,
                    updatedAt               // timestamp
            ));

            lastOffset = Math.max(lastOffset, updatedAt);
        }

        if (!records.isEmpty()) {
            log.info("📤 Publishing {} customer records to topic [{}]",
                    records.size(), topic);
        } else {
            log.debug("No new CRM updates since last poll");
        }

        return records;
    }

    @Override
    public void stop() {
        log.info("CrmSourceTask stopped");
    }

    @Override
    public String version() {
        return "1.0.0";
    }

    // -------------------------------------------------------
    // SIMULATED CRM DATA
    // In production: HTTP GET /api/customers?updated_since=X
    // -------------------------------------------------------
    private List<Map<String, Object>> buildSampleCrmData() {
        long now = Instant.now().toEpochMilli();

        List<Map<String, Object>> data = new ArrayList<>();

        data.add(buildCustomer("cust-001", "alice@example.com",
                "Alice Smith",   "PREMIUM",  1500.00, now - 5000));
        data.add(buildCustomer("cust-002", "bob@example.com",
                "Bob Jones",     "STANDARD",  300.00, now - 4000));
        data.add(buildCustomer("cust-003", "carol@example.com",
                "Carol White",   "PREMIUM",  2200.00, now - 3000));
        data.add(buildCustomer("cust-004", "dave@example.com",
                "Dave Brown",    "NEW",         0.00, now - 2000));
        data.add(buildCustomer("cust-005", "eve@example.com",
                "Eve Davis",     "STANDARD",  750.00, now - 1000));

        return data;
    }

    private Map<String, Object> buildCustomer(
            String id, String email, String name,
            String segment, double ltv, long updatedAt) {
        Map<String, Object> customer = new HashMap<>();
        customer.put("customerId",    id);
        customer.put("email",         email);
        customer.put("name",          name);
        customer.put("segment",       segment);
        customer.put("lifetimeValue", ltv);
        customer.put("createdAt",     updatedAt - 86400000L); // 1 day before
        customer.put("updatedAt",     updatedAt);
        return customer;
    }
}
