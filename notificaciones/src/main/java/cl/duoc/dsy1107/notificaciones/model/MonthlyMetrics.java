package cl.duoc.dsy1107.notificaciones.model;

// Same shape as the message published by analitica to vacaciones-metricas.
public record MonthlyMetrics(String period, long created, long approved, long rejected, long approvedDays) {
}