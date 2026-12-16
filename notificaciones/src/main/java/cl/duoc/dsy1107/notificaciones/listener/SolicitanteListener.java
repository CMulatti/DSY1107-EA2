package cl.duoc.dsy1107.notificaciones.listener;

import cl.duoc.dsy1107.notificaciones.evento.EventoInvalidoException;
import cl.duoc.dsy1107.notificaciones.evento.EventoParser;
import cl.duoc.dsy1107.notificaciones.evento.SolicitudEvento;
import cl.duoc.dsy1107.notificaciones.exception.ErrorTransitorioException;
import cl.duoc.dsy1107.notificaciones.service.CorreoSimulado;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.io.IOException;

/**
 * Consumidor del caso 2: avisa al solicitante que su solicitud fue decidida.
 * El "correo" es simulado: solo se escribe en el log.
 */
@Component
public class SolicitanteListener {

    private static final Logger log = LoggerFactory.getLogger(SolicitanteListener.class);

    // How many times we try a message that fails with a temporary error, and the wait between tries.
    private static final int MAX_INTENTOS = 3;
    private static final long ESPERA_MS = 2000;

    private final EventoParser parser;
    private final CorreoSimulado correo;

    public SolicitanteListener(EventoParser parser, CorreoSimulado correo) {
        this.parser = parser;
        this.correo = correo;
    }

    // El nombre viene del application.yaml (app.rabbit.solicitante.queue).
    @RabbitListener(queues = "${app.rabbit.solicitante.queue}")
    public void recibir(String mensaje,
                        Channel canal,
                        @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws IOException, InterruptedException {

        int intento = 1;
        while (true) {
            try {
                SolicitudEvento evento = parser.parsear(mensaje);
                log.info("[SOLICITANTE] Evento recibido: {}", evento.messageId());

                if (!"APROBADA".equals(evento.estado()) && !"RECHAZADA".equals(evento.estado())) {
                    throw new EventoInvalidoException("Una solicitud decidida debe estar APROBADA o RECHAZADA");
                }

                String comentario = evento.comentarioAprobador() == null
                        ? "(sin comentario)" : evento.comentarioAprobador();

                correo.enviar(evento.messageId(), evento.solicitanteEmail(),
                        "tu solicitud #" + evento.solicitudId() + " fue " + evento.estado()
                                + ". Comentario del aprobador: " + comentario);

                canal.basicAck(deliveryTag, false);
                log.info("[SOLICITANTE] ACK enviado (deliveryTag={})", deliveryTag);
                return; // done

            } catch (ErrorTransitorioException e) {
                // Temporary error: it may work if we try again.
                if (intento >= MAX_INTENTOS) {
                    log.error("[SOLICITANTE] [FAILED] intento {}/{}, no quedan reintentos: {}",
                            intento, MAX_INTENTOS, e.getMessage());
                    canal.basicNack(deliveryTag, false, false); // false = do not requeue: it goes to the DLQ
                    log.warn("[SOLICITANTE] [DLQ] mensaje enviado a la DLQ (deliveryTag={})", deliveryTag);
                    return;
                }
                log.warn("[SOLICITANTE] [FAILED] intento {}/{} (error temporal): {}. Reintentando en {} ms",
                        intento, MAX_INTENTOS, e.getMessage(), ESPERA_MS);
                Thread.sleep(ESPERA_MS);
                intento++;

            } catch (Exception e) {
                // Any other error is permanent (broken JSON, invalid state...): retrying would fail the same way.
                log.error("[SOLICITANTE] [FAILED] error permanente, no se reintenta: {}", e.getMessage());
                canal.basicNack(deliveryTag, false, false);
                log.warn("[SOLICITANTE] [DLQ] mensaje enviado a la DLQ (deliveryTag={})", deliveryTag);
                return;
            }
        }
    }
}