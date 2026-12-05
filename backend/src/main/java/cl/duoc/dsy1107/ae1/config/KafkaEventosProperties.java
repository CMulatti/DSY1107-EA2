package cl.duoc.dsy1107.ae1.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Kafka settings for the solicitud events, read from application.yaml (app.kafka). */
@ConfigurationProperties(prefix = "app.kafka")
public record KafkaEventosProperties(
        boolean enabled,
        String topicEventos) {
}