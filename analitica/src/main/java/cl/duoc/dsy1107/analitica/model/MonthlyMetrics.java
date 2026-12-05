package cl.duoc.dsy1107.analitica.model;

// Current counters of one month. Published to vacaciones-metricas with the period as key.
public record MonthlyMetrics(
        String period,      // yyyy-MM
        long created,
        long approved,
        long rejected,
        long approvedDays) {
}