package cl.duoc.dsy1107.analitica.messaging;

import cl.duoc.dsy1107.analitica.model.MonthlyMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class MetricsPublisher {

    private static final Logger log = LoggerFactory.getLogger(MetricsPublisher.class);

    private final KafkaTemplate<String, MonthlyMetrics> kafkaTemplate;
    private final String topic;

    public MetricsPublisher(KafkaTemplate<String, MonthlyMetrics> kafkaTemplate,
                            @Value("${app.kafka.topics.metricas}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    // The key is the period, so all updates of a month go to the same partition (in order).
    // The topic is compacted: Kafka eventually keeps only the latest value per month.
    public void publish(MonthlyMetrics metrics) {
        try {
            kafkaTemplate.send(topic, metrics.period(), metrics).whenComplete((result, ex) -> {
                if (ex != null) {
                    log.error("[METRICS-OUT] Could not publish {}: {}", metrics.period(), ex.toString());
                } else {
                    log.info("[METRICS-OUT] Published {} to partition={} offset={} (approved={})",
                            metrics.period(),
                            result.getRecordMetadata().partition(),
                            result.getRecordMetadata().offset(),
                            metrics.approved());
                }
            });
        } catch (Exception e) {
            // The counters are already saved in MySQL; a publish failure must not fail the event.
            log.error("[METRICS-OUT] Could not publish {}: {}", metrics.period(), e.toString());
        }
    }
}