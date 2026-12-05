package cl.duoc.dsy1107.analitica.listener;

import cl.duoc.dsy1107.analitica.model.SolicitudEvento;
import cl.duoc.dsy1107.analitica.service.MetricsService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

/** Receives the events from Kafka and hands them to the service. No business logic here. */
@Component
public class EventoListener {

    private static final Logger log = LoggerFactory.getLogger(EventoListener.class);

    private final MetricsService service;

    public EventoListener(MetricsService service) {
        this.service = service;
    }

    // The group id comes from spring.kafka.consumer.group-id (analitica-eventos).
    @KafkaListener(topics = "${app.kafka.topics.eventos}")
    public void onEvento(SolicitudEvento event,
                         @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                         @Header(KafkaHeaders.OFFSET) long offset) {
        log.info("[EVENTO] Received partition={} offset={} {}", partition, offset,
                event == null ? null : event.messageId());
        service.process(event);
    }
}