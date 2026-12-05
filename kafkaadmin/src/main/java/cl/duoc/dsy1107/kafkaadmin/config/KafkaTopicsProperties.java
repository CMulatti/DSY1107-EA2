package cl.duoc.dsy1107.kafkaadmin.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Reads the topics and their settings from application.yaml (app.kafka.topics). */
@ConfigurationProperties(prefix = "app.kafka.topics")
public record KafkaTopicsProperties(Topic eventos, Topic metricas, Topic dlt) {

    public record Topic(
            String name,
            int partitions,
            int replicas,
            String cleanupPolicy,
            long retentionMs) {
    }
}