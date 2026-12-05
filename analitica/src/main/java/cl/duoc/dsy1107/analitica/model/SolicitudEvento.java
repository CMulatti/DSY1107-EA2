package cl.duoc.dsy1107.analitica.model;

/**
 * The event that arrives from the backend through Kafka.
 * It has the same fields as the backend's SolicitudEvento, so the JSON matches.
 * (Each microservice keeps its own copy of the DTO.)
 */
public record SolicitudEvento(
        String messageId,
        String tipo,
        Long solicitudId,
        String solicitanteEmail,
        String fechaInicio,
        String fechaFin,
        String estado,
        String comentarioAprobador,
        String ocurridoEn) {
}