package cl.duoc.dsy1107.kafkaadmin.admin;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import org.springframework.web.bind.annotation.*;

import java.util.List;

/**the endpoints under /api/groups, including reset-offsets
 *
 */

@RestController
@RequestMapping("/api/groups")
public class GroupController {

    public record ResetOffsetsRequest(@NotBlank String topic, @NotBlank String to) {
    }

    private final GroupAdminService service;

    public GroupController(GroupAdminService service) {
        this.service = service;
    }

    @GetMapping
    public List<String> list() {
        return service.list();
    }

    @GetMapping("/{groupId}")
    public GroupAdminService.GroupDetail describe(@PathVariable String groupId) {
        return service.describe(groupId);
    }

    @PostMapping("/{groupId}/reset-offsets")
    public GroupAdminService.GroupDetail resetOffsets(
            @PathVariable String groupId, @Valid @RequestBody ResetOffsetsRequest request) {
        return service.resetOffsets(groupId, request.topic(), request.to());
    }
}