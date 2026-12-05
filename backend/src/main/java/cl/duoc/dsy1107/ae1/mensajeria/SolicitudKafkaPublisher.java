package cl.duoc.dsy1107.ae1.mensajeria;

import cl.duoc.dsy1107.ae1.config.KafkaEventosProperties;
import cl.duoc.dsy1107.ae1.solicitudes.Solicitud;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Clock;

/**
 * Publishes the solicitud events to Kafka (topic vacaciones-eventos).
 * It never throws: if Kafka fails, the error is logged and the request continues.
 */
@Component
public class SolicitudKafkaPublisher {

    private static final Logger log = LoggerFactory.getLogger(SolicitudKafkaPublisher.class);

    private final KafkaTemplate<String, SolicitudEvento> kafkaTemplate;
    private final KafkaEventosProperties props;
    private final Clock reloj;

    public SolicitudKafkaPublisher(KafkaTemplate<String, SolicitudEvento> kafkaTemplate,
                                   KafkaEventosProperties props, Clock reloj) {
        this.kafkaTemplate = kafkaTemplate;
        this.props = props;
        this.reloj = reloj;
    }

    public void solicitudCreada(Solicitud solicitud) {
        publicar("creada", solicitud);
    }

    public void solicitudDecidida(Solicitud solicitud) {
        publicar("decidida", solicitud);
    }

    private void publicar(String tipo, Solicitud solicitud) {
        if (!props.enabled()) {
            log.debug("[KAFKA] Kafka is disabled, event '{}' not published", tipo);
            return;
        }
        try {
            SolicitudEvento evento = SolicitudEvento.de(tipo, solicitud, reloj.instant());

            // The key is the solicitud id: all events of one solicitud go to the same partition, in order.
            String key = String.valueOf(solicitud.getId());

            // send() does not wait for the broker: the result arrives later, in whenComplete.
            kafkaTemplate.send(props.topicEventos(), key, evento).whenComplete((result, error) -> {
                if (error != null) {
                    log.error("[KAFKA] Could not publish {}: {}", evento.messageId(), error.getMessage());
                } else {
                    log.info("[KAFKA] Event published: {} (partition {}, offset {})",
                            evento.messageId(),
                            result.getRecordMetadata().partition(),
                            result.getRecordMetadata().offset());
                }
            });

        } catch (Exception e) {
            log.error("[KAFKA] Could not publish {}: {}", tipo, e.getMessage());
        }
    }
}