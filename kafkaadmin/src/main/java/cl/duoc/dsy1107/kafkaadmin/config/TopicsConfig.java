package cl.duoc.dsy1107.kafkaadmin.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declares the topics. On startup, Spring (KafkaAdmin) creates any topic that does not exist yet.
 * Configuration only: there is no logic here.
 * Spring Boot autoconfigures a KafkaAdmin bean when spring-kafka is on the classpath.
 * When the application starts, KafkaAdmin looks for every NewTopic bean in the context, which includes our three.
 * It connects to the brokers and, for each topic, creates it if it doesn't exist. If it does exist, it leaves it alone, or updates its configuration if modify-topic-configs is on.
 */
@Configuration
@EnableConfigurationProperties(KafkaTopicsProperties.class)
public class TopicsConfig {

    @Bean
    public NewTopic topicEventos(KafkaTopicsProperties props) {
        return construir(props.eventos());
    }

    @Bean
    public NewTopic topicMetricas(KafkaTopicsProperties props) {
        return construir(props.metricas());
    }

    @Bean
    public NewTopic topicDlt(KafkaTopicsProperties props) {
        return construir(props.dlt());
    }

    @Bean
    public NewTopic topicDltMetricas(KafkaTopicsProperties props) {
        return construir(props.dltMetricas());
    }

    private NewTopic construir(KafkaTopicsProperties.Topic t) {
        return TopicBuilder.name(t.name())
                .partitions(t.partitions())
                .replicas(t.replicas())
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, t.cleanupPolicy())
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(t.retentionMs()))
                .build();
    }

}