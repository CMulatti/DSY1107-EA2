package cl.duoc.dsy1107.analitica.simulator;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

// Only exists when app.simulador.enabled=true, so it can be switched off outside demos.
@RestController
@RequestMapping("/api/simulador")
@ConditionalOnProperty(name = "app.simulador.enabled", havingValue = "true")
public class SimulatorController {

    private final SimulatorService service;

    public SimulatorController(SimulatorService service) {
        this.service = service;
    }

    // POST /api/simulador/vacaciones?cantidad=200
    @PostMapping("/vacaciones")
    public SimulationResult run(@RequestParam(defaultValue = "100") int cantidad) {
        if (cantidad < 1 || cantidad > 5000) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "cantidad debe estar entre 1 y 5000");
        }
        int events = service.simulate(cantidad);
        return new SimulationResult(cantidad, events);
    }

    public record SimulationResult(int solicitudes, int eventos) {
    }
}