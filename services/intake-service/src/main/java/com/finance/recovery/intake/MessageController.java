package com.finance.recovery.intake;

import com.finance.recovery.integrity.Payload;
import com.finance.recovery.integrity.SourceEntry;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/messages")
public class MessageController {
    public record Submit(@NotBlank @Pattern(regexp = "[a-z0-9-]{1,40}") String stream,
            @NotBlank @Size(max = 80) String messageKey, @NotBlank @Size(max = 80) String debtorRef,
            @NotBlank @Size(max = 80) String creditorRef, @Positive long amountMinor,
            @NotBlank @Pattern(regexp = "[A-Z]{3}") String currency) {}

    public record Accepted(String stream, long sequence, String messageKey, String digest) {}

    private final IntakeService intake;

    public MessageController(IntakeService intake) {
        this.intake = intake;
    }

    /** 202 means journalled. The message key makes a client retry safe. */
    @PostMapping
    public ResponseEntity<Accepted> submit(@Valid @RequestBody Submit body,
            @RequestHeader(value = "traceparent", required = false) String traceparent) {
        try {
            SourceEntry entry = intake.accept(body.stream(), body.messageKey(), new Payload(body.debtorRef(),
                    body.creditorRef(), body.amountMinor(), body.currency(), "INSTRUCTED"), traceparent);
            return ResponseEntity.accepted()
                    .body(new Accepted(entry.stream(), entry.sequence(), entry.messageKey(), entry.digest()));
        } catch (IntakeService.IdentityConflict e) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, e.getMessage(), e);
        }
    }
}
