package cl.duoc.dsy1107.notificaciones.service;

import cl.duoc.dsy1107.notificaciones.exception.InvalidMetricsException;
import cl.duoc.dsy1107.notificaciones.model.MonthlyMetrics;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
public class CoberturaService {

    private final int threshold;

    // Months we already alerted about, so the same month does not alert on every update.
    // In memory only: after a restart a month may alert once more (documented limitation).
    private final Set<String> alerted = ConcurrentHashMap.newKeySet();

    public CoberturaService(@Value("${app.cobertura.umbral-aprobadas}") int threshold) {
        this.threshold = threshold;
    }

    // Returns true if a NEW coverage alert must be raised for this month.
    public boolean evaluate(MonthlyMetrics metrics) {
        validate(metrics);
        if (metrics.approved() >= threshold) {
            return alerted.add(metrics.period());   // true only the first time
        }
        return false;
    }

    public int threshold() {
        return threshold;
    }

    private void validate(MonthlyMetrics m) {
        if (m == null) {
            throw new InvalidMetricsException("metrics message is empty");
        }
        if (m.period() == null || !m.period().matches("\\d{4}-\\d{2}")) {
            throw new InvalidMetricsException("period must look like yyyy-MM");
        }
        if (m.created() < 0 || m.approved() < 0 || m.rejected() < 0 || m.approvedDays() < 0) {
            throw new InvalidMetricsException("counters cannot be negative");
        }
    }
}