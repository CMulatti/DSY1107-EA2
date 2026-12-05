package cl.duoc.dsy1107.analitica.listener;

import cl.duoc.dsy1107.analitica.messaging.MetricsPublisher;
import cl.duoc.dsy1107.analitica.model.SolicitudEvento;
import cl.duoc.dsy1107.analitica.persistence.MetricsRepository;
import cl.duoc.dsy1107.analitica.service.MetricsService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class EventoListener {

    private static final Logger log = LoggerFactory.getLogger(EventoListener.class);

    private final MetricsService service;
    private final MetricsRepository repository;
    private final MetricsPublisher publisher;

    public EventoListener(MetricsService service,
                          MetricsRepository repository,
                          MetricsPublisher publisher) {
        this.service = service;
        this.repository = repository;
        this.publisher = publisher;
    }

    // The group id comes from spring.kafka.consumer.group-id (analitica-eventos).
    @KafkaListener(topics = "${app.kafka.topics.eventos}")
    public void onEvento(SolicitudEvento event,
                         @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                         @Header(KafkaHeaders.OFFSET) long offset) {
        log.info("[EVENTO] Received partition={} offset={} {}", partition, offset,
                event == null ? null : event.messageId());

        // process() returns the month that changed, or null if the event was a duplicate.
        String period = service.process(event);

        // The transaction is already committed here, so we publish the saved counters.
        if (period != null) {
            repository.findByPeriod(period).ifPresent(publisher::publish);
        }
    }
}