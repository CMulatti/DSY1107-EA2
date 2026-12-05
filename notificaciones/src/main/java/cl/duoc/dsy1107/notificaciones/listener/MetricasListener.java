package cl.duoc.dsy1107.notificaciones.listener;

import cl.duoc.dsy1107.notificaciones.model.MonthlyMetrics;
import cl.duoc.dsy1107.notificaciones.service.CoberturaService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class MetricasListener {

    private static final Logger log = LoggerFactory.getLogger(MetricasListener.class);

    private final CoberturaService service;

    public MetricasListener(CoberturaService service) {
        this.service = service;
    }

    // The group id comes from spring.kafka.consumer.group-id (notificaciones-cobertura).
    @KafkaListener(topics = "${app.kafka.topics.metricas}")
    public void onMetricas(MonthlyMetrics metrics,
                           @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                           @Header(KafkaHeaders.OFFSET) long offset) {
        log.info("[METRICAS] Received partition={} offset={} {}", partition, offset,
                metrics == null ? null : metrics.period());

        if (service.evaluate(metrics)) {
            log.warn("[ALERT] Coverage risk in {}: {} approved vacations (threshold {}), {} days off",
                    metrics.period(), metrics.approved(), service.threshold(), metrics.approvedDays());
        }
    }
}