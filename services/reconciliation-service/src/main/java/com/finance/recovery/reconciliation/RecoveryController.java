package com.finance.recovery.reconciliation;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestController;

/** Operator API. Every decision needs a named person and a reason, and both are stored. */
@RestController
@RequestMapping("/api")
public class RecoveryController {
    public record Resolve(@NotNull RecoveryService.Resolution resolution, @NotBlank @Size(max = 200) String person,
            @NotBlank @Size(max = 2000) String note) {}

    public record Reassess(@NotBlank @Size(max = 200) String person, @NotBlank @Size(max = 2000) String reason) {}

    public record ActivatePolicy(@Positive int revision, @NotBlank @Size(max = 200) String person) {}

    private final RecoveryService recovery;

    public RecoveryController(RecoveryService recovery) {
        this.recovery = recovery;
    }

    @GetMapping("/streams/{stream}/report")
    public RecoveryService.Report report(@PathVariable("stream") String stream) {
        return recovery.report(stream);
    }

    @PostMapping("/streams/{stream}/reconcile")
    public RecoveryService.Report reconcile(@PathVariable("stream") String stream) {
        return recovery.reconcile(stream);
    }

    @GetMapping("/exceptions")
    public List<RecoveryService.OpenException> exceptions(
            @RequestParam(value = "all", defaultValue = "false") boolean all) {
        return recovery.exceptions(!all);
    }

    @PostMapping("/exceptions/{id}/resolve")
    public ResponseEntity<Void> resolve(@PathVariable("id") long id, @Valid @RequestBody Resolve body) {
        return recovery.resolve(id, body.resolution(), body.person(), body.note())
                ? ResponseEntity.noContent().build() : ResponseEntity.notFound().build();
    }

    @PostMapping("/messages/{key}/reassess")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public void reassess(@PathVariable("key") String key, @Valid @RequestBody Reassess body) {
        recovery.reassess(key, body.person(), body.reason());
    }

    @PostMapping("/policy")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void activate(@Valid @RequestBody ActivatePolicy body) {
        recovery.activatePolicy(body.revision(), body.person());
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<String> invalid(IllegalArgumentException e) {
        return ResponseEntity.badRequest().body(e.getMessage());
    }
}
