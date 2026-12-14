package cl.duoc.dsy1107.kafkaadmin.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Reads the topics and their settings from application.yaml (app.kafka.topics). */
@ConfigurationProperties(prefix = "app.kafka.topics")
public record KafkaTopicsProperties(Topic eventos, Topic metricas, Topic dlt, Topic dltMetricas) { //Each field is one topic: the two main ones (eventos, metricas) and the dead-letter of each

    public record Topic(
            String name,
            int partitions,
            int replicas,
            String cleanupPolicy,
            long retentionMs) {
    }
}