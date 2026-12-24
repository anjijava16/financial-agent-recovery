package com.finance.recovery.integrity;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The same vectors are checked by the Python agents. A mismatch would make every review unusable. */
class IntegrityVectorsTest {
    private final JsonNode v;

    IntegrityVectorsTest() throws Exception {
        try (var in = getClass().getResourceAsStream("/vectors/integrity.json")) {
            v = new ObjectMapper().readTree(in);
        }
    }

    private Payload payload() {
        JsonNode p = v.get("payload");
        return new Payload(p.get("debtorRef").asText(), p.get("creditorRef").asText(), p.get("amountMinor").asLong(),
                p.get("currency").asText(), p.get("lifecycle").asText());
    }

    private Proposal proposal() {
        JsonNode p = v.get("proposal");
        return new Proposal(p.get("eventId").asText(), p.get("taskId").asText(), v.get("stream").asText(),
                v.get("sequence").asLong(), v.get("messageKey").asText(), payload(), v.get("digest").asText(),
                p.get("policyRevision").asInt(), p.get("epoch").asLong(), p.get("actor").asText(),
                p.get("signature").asText());
    }

    private Review review(String decision) {
        JsonNode q = v.get("review");
        return new Review(q.get("eventId").asText(), q.get("taskId").asText(), q.get("proposalEventId").asText(),
                v.get("messageKey").asText(), v.get("digest").asText(), q.get("policyRevision").asInt(),
                q.get("role").asText(), q.get("actor").asText(), decision, q.get("modelId").asText(),
                q.get("decisionMode").asText(), q.get("signature").asText());
    }

    private Actors actors() {
        String key = v.get("publicKey").asText();
        return new Actors(Map.of("planner-1", "PLANNER:" + key, "validation-1", "VALIDATION:" + key));
    }

    @Test
    void digestAndSignaturesMatchThePythonAgents() {
        assertEquals(v.get("digest").asText(),
                Canonical.digest(v.get("stream").asText(), v.get("sequence").asLong(), v.get("messageKey").asText(), payload()));
        var binding = new ReviewBinding(actors());
        assertTrue(binding.authentic(proposal()));
        assertTrue(binding.violation(review("ALLOW"), proposal(), 1).isEmpty());
    }

    @Test
    void changingASignedDecisionOrClaimingAnotherRoleIsDetected() {
        assertEquals("UNAUTHENTICATED_REVIEW",
                new ReviewBinding(actors()).violation(review("DENY"), proposal(), 1).orElseThrow());
        var otherRole = new Actors(Map.of("validation-1", "RISK:" + v.get("publicKey").asText()));
        assertEquals("UNAUTHENTICATED_REVIEW",
                new ReviewBinding(otherRole).violation(review("ALLOW"), proposal(), 1).orElseThrow());
    }

    @Test
    void fieldBoundariesCannotBeShifted() {
        assertNotEquals(java.util.HexFormat.of().formatHex(Canonical.bytes("ab", "c")),
                java.util.HexFormat.of().formatHex(Canonical.bytes("a", "bc")));
        assertFalse(Ed25519.verify(Ed25519.publicKey(v.get("publicKey").asText()), new byte[0], "not base64!"));
    }

    @Test
    void reducedControlsNeedAnExplicitSwitch() {
        assertEquals(Controls.FULL, Controls.parse("1111", false));
        assertThrows(IllegalArgumentException.class, () -> Controls.parse("1101", false));
        assertFalse(Controls.parse("1101", true).approval());
    }
}
