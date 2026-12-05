package cl.duoc.dsy1107.kafkaadmin.admin;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/dead-letters")
public class DeadLetterController {

    private final DeadLetterService service;

    public DeadLetterController(DeadLetterService service) {
        this.service = service;
    }

    @GetMapping
    public List<DeadLetterService.DeadLetter> list(
            @RequestParam(defaultValue = "vacaciones-eventos.DLT") String topic,
            @RequestParam(defaultValue = "50") int limit) {
        return service.read(topic, limit);
    }
}