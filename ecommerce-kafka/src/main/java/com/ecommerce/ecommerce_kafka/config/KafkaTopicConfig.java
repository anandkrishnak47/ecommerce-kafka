package com.ecommerce.ecommerce_kafka.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Value("${kafka.topics.orders}")
    private String ordersTopic;

    @Value("${kafka.topics.inventory}")
    private String inventoryTopic;

    @Value("${kafka.topics.fraud-alerts}")
    private String fraudAlertsTopic;

    @Value("${kafka.topics.analytics}")
    private String analyticsTopic;

    @Value("${kafka.topics.dlq}")
    private String dlqTopic;

    @Bean
    public NewTopic ordersTopic() {
        return TopicBuilder.name(ordersTopic)
                .partitions(3)
                .replicas(1)        // 1 for local, 3 for production
                .config("min.insync.replicas", "1")
                .config("retention.ms", String.valueOf(7 * 24 * 60 * 60 * 1000L))
                .config("compression.type", "lz4")
                .build();
    }

    @Bean
    public NewTopic inventoryTopic() {
        return TopicBuilder.name(inventoryTopic)
                .partitions(3)
                .replicas(1)
                .config("cleanup.policy", "compact")   // keep only latest per key
                .config("min.cleanable.dirty.ratio", "0.1")
                .build();
    }

    @Bean
    public NewTopic fraudAlertsTopic() {
        return TopicBuilder.name(fraudAlertsTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic analyticsTopic() {
        return TopicBuilder.name(analyticsTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic deadLetterTopic() {
        return TopicBuilder.name(dlqTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
