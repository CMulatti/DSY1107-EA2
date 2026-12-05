package cl.duoc.dsy1107.analitica.api;

import cl.duoc.dsy1107.analitica.model.MonthlyMetrics;
import cl.duoc.dsy1107.analitica.persistence.MetricsRepository;
import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/analitica")
public class MetricasController {

    private final MetricsRepository repository;

    public MetricasController(MetricsRepository repository) {
        this.repository = repository;
    }

    // All months, ordered by period.
    @GetMapping("/metricas")
    public List<MonthlyMetrics> listAll() {
        return repository.findAll();
    }

    // One month, e.g. /api/analitica/metricas/2027-04
    @GetMapping("/metricas/{period}")
    public MonthlyMetrics getOne(@PathVariable String period) {
        return repository.findByPeriod(period)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND,
                        "No hay métricas para " + period));
    }
}