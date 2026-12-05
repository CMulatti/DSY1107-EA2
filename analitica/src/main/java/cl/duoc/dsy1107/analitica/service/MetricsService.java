package cl.duoc.dsy1107.analitica.service;

import cl.duoc.dsy1107.analitica.exception.InvalidEventException;
import cl.duoc.dsy1107.analitica.model.SolicitudEvento;
import cl.duoc.dsy1107.analitica.persistence.MetricsRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDate;
import java.time.YearMonth;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;

/** The business logic: validate an event, skip duplicates, update the monthly counters. */
@Service
public class MetricsService {

    private static final Logger log = LoggerFactory.getLogger(MetricsService.class);

    private final MetricsRepository repository;

    public MetricsService(MetricsRepository repository) {
        this.repository = repository;
    }

    /**
     * Everything below runs in ONE database transaction: the "processed" mark and the counter
     * update are saved together or not at all. If the counters fail, the mark is rolled back,
     * so a retry processes the event again instead of skipping it as a duplicate.
     */
    @Transactional
    public String process(SolicitudEvento event) {
        // 1. A broken event is rejected before touching the database (permanent error).
        validate(event);
        LocalDate start = parseDate(event.fechaInicio(), "fechaInicio");
        LocalDate end = parseDate(event.fechaFin(), "fechaFin");
        if (end.isBefore(start)) {
            throw new InvalidEventException("fechaFin is before fechaInicio");
        }

        // 2. Idempotency: if we already processed this messageId, do nothing.
        if (!repository.markProcessed(event.messageId())) {
            log.info("[METRICS] Duplicate ignored: {}", event.messageId());
            return null;
        }

        // 3. Update the counters of the month in which the vacation starts.
        String period = YearMonth.from(start).toString();           // e.g. 2027-01
        long days = ChronoUnit.DAYS.between(start, end) + 1;        // calendar days, both ends included

        if ("creada".equals(event.tipo())) {
            repository.addToPeriod(period, 1, 0, 0, 0);
        } else if ("APROBADA".equals(event.estado())) {
            repository.addToPeriod(period, 0, 1, 0, days);
        } else {
            repository.addToPeriod(period, 0, 0, 1, 0);             // RECHAZADA
        }
        log.info("[METRICS] Counted {} for {} ({})", event.tipo(), period, event.messageId());
        return period;
    }

    private void validate(SolicitudEvento event) {
        if (event == null) {
            throw new InvalidEventException("The event is empty");
        }
        if (event.messageId() == null || event.messageId().isBlank()) {
            throw new InvalidEventException("messageId is required");
        }
        boolean created = "creada".equals(event.tipo());
        boolean decided = "decidida".equals(event.tipo());
        if (!created && !decided) {
            throw new InvalidEventException("Unknown tipo: " + event.tipo());
        }
        if (decided && !"APROBADA".equals(event.estado()) && !"RECHAZADA".equals(event.estado())) {
            throw new InvalidEventException("A decided event must be APROBADA or RECHAZADA, not " + event.estado());
        }
    }

    private LocalDate parseDate(String value, String field) {
        try {
            return LocalDate.parse(value);
        } catch (DateTimeParseException | NullPointerException e) {
            throw new InvalidEventException(field + " is not a valid date: " + value);
        }
    }
}