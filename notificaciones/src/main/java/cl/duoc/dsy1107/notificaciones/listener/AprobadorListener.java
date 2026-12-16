package cl.duoc.dsy1107.notificaciones.listener;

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

/** the loop keeps trying while the error is temporary.
A good run ends with the ACK and return. A temporary error waits and loops, until the last attempt sends it to the DLQ.
Any other error goes straight to the DLQ.*/

@Component
public class AprobadorListener {

    private static final Logger log = LoggerFactory.getLogger(AprobadorListener.class);

    // How many times we try a message that fails with a temporary error, and the wait between tries.
    private static final int MAX_INTENTOS = 3;
    private static final long ESPERA_MS = 2000;

    private final EventoParser parser;
    private final CorreoSimulado correo;

    public AprobadorListener(EventoParser parser, CorreoSimulado correo) {
        this.parser = parser;
        this.correo = correo;
    }

    // El nombre viene del application.yaml (app.rabbit.aprobador.queue).
    @RabbitListener(queues = "${app.rabbit.aprobador.queue}")
    public void recibir(String mensaje,
                        Channel canal,
                        @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws IOException, InterruptedException {

        int intento = 1;
        while (true) {
            try {
                SolicitudEvento evento = parser.parsear(mensaje);
                log.info("[APROBADOR] Evento recibido: {}", evento.messageId());

                correo.enviar(evento.messageId(), "aprobador",
                        "nueva solicitud #" + evento.solicitudId() + " de " + evento.solicitanteEmail()
                                + ", del " + evento.fechaInicio() + " al " + evento.fechaFin());

                canal.basicAck(deliveryTag, false);
                log.info("[APROBADOR] ACK enviado (deliveryTag={})", deliveryTag);
                return; // done

            } catch (ErrorTransitorioException e) {
                // Temporary error: it may work if we try again.
                if (intento >= MAX_INTENTOS) {
                    log.error("[APROBADOR] [FAILED] intento {}/{}, no quedan reintentos: {}",
                            intento, MAX_INTENTOS, e.getMessage());
                    canal.basicNack(deliveryTag, false, false); // false = do not requeue: it goes to the DLQ
                    log.warn("[APROBADOR] [DLQ] mensaje enviado a la DLQ (deliveryTag={})", deliveryTag);
                    return;
                }
                log.warn("[APROBADOR] [FAILED] intento {}/{} (error temporal): {}. Reintentando en {} ms",
                        intento, MAX_INTENTOS, e.getMessage(), ESPERA_MS);
                Thread.sleep(ESPERA_MS);
                intento++;

            } catch (Exception e) {
                // Any other error is permanent (broken JSON, missing fields...): retrying would fail the same way.
                log.error("[APROBADOR] [FAILED] error permanente, no se reintenta: {}", e.getMessage());
                canal.basicNack(deliveryTag, false, false);
                log.warn("[APROBADOR] [DLQ] mensaje enviado a la DLQ (deliveryTag={})", deliveryTag);
                return;
            }
        }
    }
}