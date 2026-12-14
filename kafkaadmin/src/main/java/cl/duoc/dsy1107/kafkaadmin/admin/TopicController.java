package cl.duoc.dsy1107.kafkaadmin.admin;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.net.URI;
import java.util.List;
import java.util.Map;

/** the REST endpoints under /api/topics:
 * list, describe, create, change config, increase partitions, delete
 */

@RestController
@RequestMapping("/api/topics")
public class TopicController {

    public record CreateTopicRequest(
            @NotBlank String name,
            @Min(1) int partitions,
            @Min(1) int replicas,
            Map<String, String> configs) {
    }

    public record UpdateConfigRequest(@NotEmpty Map<String, String> configs) {
    }

    public record IncreasePartitionsRequest(@Min(1) int totalPartitions) {
    }

    private final TopicAdminService service;

    public TopicController(TopicAdminService service) {
        this.service = service;
    }

    @GetMapping
    public List<TopicAdminService.TopicSummary> list() {
        return service.list();
    }

    @GetMapping("/{name}")
    public TopicAdminService.TopicDetail describe(@PathVariable String name) {
        return service.describe(name);
    }

    @PostMapping
    public ResponseEntity<Void> create(@Valid @RequestBody CreateTopicRequest request) {
        service.create(request.name(), request.partitions(), request.replicas(), request.configs());
        return ResponseEntity.created(URI.create("/api/topics/" + request.name())).build();
    }

    @PutMapping("/{name}/config")
    public TopicAdminService.TopicDetail updateConfig(
            @PathVariable String name, @Valid @RequestBody UpdateConfigRequest request) {
        service.updateConfig(name, request.configs());
        return service.describe(name);
    }

    @PutMapping("/{name}/partitions")
    public TopicAdminService.TopicDetail increasePartitions(
            @PathVariable String name, @Valid @RequestBody IncreasePartitionsRequest request) {
        service.increasePartitions(name, request.totalPartitions());
        return service.describe(name);
    }

    @DeleteMapping("/{name}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void delete(@PathVariable String name) {
        service.delete(name);
    }
}

