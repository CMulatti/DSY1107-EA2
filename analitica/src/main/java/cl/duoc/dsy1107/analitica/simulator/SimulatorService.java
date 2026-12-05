package cl.duoc.dsy1107.analitica.simulator;

import cl.duoc.dsy1107.analitica.model.SolicitudEvento;
import java.time.Instant;
import java.time.LocalDate;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

// Generates fake vacation requests to simulate a company with many employees.
// For each request it sends a "creada" event and then a "decidida" event, like the real backend does.
@Service
public class SimulatorService {

    private static final Logger log = LoggerFactory.getLogger(SimulatorService.class);

    private final KafkaTemplate<String, SolicitudEvento> kafkaTemplate;
    private final String topic;

    // Starts from the current time so ids never repeat, even after a restart.
    // (A repeated id would be ignored as a duplicate by the idempotency check.)
    private final AtomicLong nextId = new AtomicLong(System.currentTimeMillis());

    public SimulatorService(KafkaTemplate<String, SolicitudEvento> kafkaTemplate,
                            @Value("${app.kafka.topics.eventos}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    // Returns the number of events sent (2 per request).
    public int simulate(int count) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        int sent = 0;

        for (int i = 0; i < count; i++) {
            long id = nextId.incrementAndGet();
            String email = "empleado" + (1 + random.nextInt(30)) + "@empresa.cl";

            // Spread the vacations over 2027; each lasts between 1 and 10 days.
            LocalDate start = LocalDate.of(2027, 1, 1).plusDays(random.nextInt(365));
            LocalDate end = start.plusDays(random.nextInt(10));

            boolean approved = random.nextInt(100) < 70;     // about 70% approved

            // Same key (the request id) for both events, so they go to the same partition
            // and the consumer always sees "creada" before "decidida".
            send(buildEvent(id, "creada", email, start, end, "PENDIENTE", null));
            send(buildEvent(id, "decidida", email, start, end,
                    approved ? "APROBADA" : "RECHAZADA",
                    approved ? "ok" : "sin cobertura"));
            sent += 2;
        }

        kafkaTemplate.flush();   // wait until everything has really been sent
        log.info("[SIMULATOR] Sent {} events for {} requests", sent, count);
        return sent;
    }

    private SolicitudEvento buildEvent(long id, String tipo, String email, LocalDate start,
                                       LocalDate end, String estado, String comentario) {
        return new SolicitudEvento("solicitud-" + id + "-" + tipo, tipo, id, email,
                start.toString(), end.toString(), estado, comentario, Instant.now().toString());
    }

    private void send(SolicitudEvento event) {
        kafkaTemplate.send(topic, String.valueOf(event.solicitudId()), event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("[SIMULATOR] Could not send {}: {}", event.messageId(), ex.toString());
                    }
                });
    }
}