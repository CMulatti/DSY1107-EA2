package cl.duoc.dsy1107.kafkaadmin.config;

import org.apache.kafka.clients.admin.Admin;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaAdmin;

/**
 * Exposes Kafka's Admin client as a bean. It is the object that can list, create,
 * alter and delete topics while the application is running.
 * Configuration only: there is no logic here.
 */
@Configuration
public class KafkaClientConfig {

    // Reuses the connection settings of Spring's KafkaAdmin (spring.kafka.bootstrap-servers).
    @Bean(destroyMethod = "close")
    public Admin kafkaAdminClient(KafkaAdmin kafkaAdmin) {
        return Admin.create(kafkaAdmin.getConfigurationProperties());
    }
}