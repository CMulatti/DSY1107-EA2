package cl.duoc.dsy1107.notificaciones.service;

import cl.duoc.dsy1107.notificaciones.exception.ErrorTransitorioException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Simulated mail sender. */
@Component
public class CorreoSimulado {

    private static final Logger log = LoggerFactory.getLogger(CorreoSimulado.class);

    // How many times to fail before working (0 = never fails). Read from application.yaml.
    private final int fallosSimulados;

    // How many times we have tried each message so far.
    private final Map<String, Integer> intentos = new ConcurrentHashMap<>();

    public CorreoSimulado(@Value("${app.correo.fallos-simulados:0}") int fallosSimulados) {
        this.fallosSimulados = fallosSimulados;
    }

    public void enviar(String messageId, String destinatario, String asunto) {
        int intento = intentos.merge(messageId, 1, Integer::sum); // count this attempt
        if (intento <= fallosSimulados) {
            throw new ErrorTransitorioException("El servicio de correo no responde (simulado), intento " + intento);
        }
        intentos.remove(messageId);
        log.info("[CORREO] (simulado) a {}: {}", destinatario, asunto);
    }
}