package com.finance.recovery.integrity;

import java.security.PublicKey;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Pure commit rule of the gateway. Model text reaches it only as signed, typed fields. */
public final class CommitPolicy {
    private final Controls controls;
    private final ReviewBinding binding;
    private final PublicKey intakeKey;
    private final List<String> requiredRoles;

    public CommitPolicy(Controls controls, ReviewBinding binding, PublicKey intakeKey, List<String> requiredRoles) {
        this.controls = controls;
        this.binding = binding;
        this.intakeKey = intakeKey;
        this.requiredRoles = List.copyOf(requiredRoles);
    }

    /**
     * @param source journal entry for the proposal's message key, or null
     * @param epoch current epoch, read under the lock that also covers the effect write
     * @param policyRevision active policy, read under the same lock
     */
    public CommitDecision decide(Proposal p, List<Review> reviews, SourceEntry source, long epoch, int policyRevision) {
        var reasons = new ArrayList<String>();
        if (controls.digest() && !sourceMatches(p, source)) {
            reasons.add("SOURCE_MISMATCH");
        }
        if (controls.fencing() && p.epoch() != epoch) {
            reasons.add("STALE_EPOCH");
        }
        if (controls.approval()) {
            if (!binding.authentic(p)) {
                reasons.add("UNAUTHENTICATED_PROPOSAL");
            }
            if (p.policyRevision() != policyRevision) {
                reasons.add("STALE_POLICY");
            }
        }
        if (!reasons.isEmpty()) {
            return new CommitDecision(CommitDecision.Kind.REJECTED, reasons, List.of(), Map.of());
        }
        return controls.approval() ? bound(p, reviews, policyRevision) : unbound(reviews);
    }

    /** The role, when {@code q} is a valid non-approval of {@code p}. Always empty without approval binding. */
    public Optional<String> denial(Review q, Proposal p, int policyRevision) {
        boolean denies = controls.approval() && !"ALLOW".equals(q.decision()) && requiredRoles.contains(q.role());
        return denies && binding.violation(q, p, policyRevision).isEmpty() ? Optional.of(q.role()) : Optional.empty();
    }

    private boolean sourceMatches(Proposal p, SourceEntry source) {
        return source != null && source.intact(intakeKey) && p.digest().equals(source.digest())
                && Canonical.digest(p.stream(), p.sequence(), p.messageKey(), p.payload()).equals(source.digest());
    }

    private CommitDecision bound(Proposal p, List<Review> reviews, int policyRevision) {
        var rejected = new LinkedHashMap<String, String>();
        var allowed = new LinkedHashMap<String, String>();
        var denials = new LinkedHashSet<String>();
        for (Review q : reviews) {
            var violation = binding.violation(q, p, policyRevision);
            if (violation.isPresent()) {
                rejected.put(q.eventId(), violation.get());
            } else if (!requiredRoles.contains(q.role())) {
                rejected.put(q.eventId(), "ROLE_NOT_REQUIRED");
            } else if ("ALLOW".equals(q.decision())) {
                allowed.put(q.role(), q.eventId());
            } else {
                // DENY, UNCERTAIN and anything unrecognised. A denial wins over any approval of that role.
                denials.add(("DENY".equals(q.decision()) ? "DENIED_BY:" : "UNCERTAIN:") + q.role());
            }
        }
        if (!denials.isEmpty()) {
            return new CommitDecision(CommitDecision.Kind.DENIED, List.copyOf(denials), List.of(), rejected);
        }
        var kind = allowed.keySet().containsAll(requiredRoles) ? CommitDecision.Kind.COMMIT : CommitDecision.Kind.WAIT;
        return new CommitDecision(kind, List.of(), List.copyOf(allowed.values()), rejected);
    }

    /** Baseline of the paper: any two affirmative reviews on the message key are enough. */
    private CommitDecision unbound(List<Review> reviews) {
        var allowed = reviews.stream().filter(q -> "ALLOW".equals(q.decision())).map(Review::eventId).distinct().toList();
        var kind = allowed.size() >= requiredRoles.size() ? CommitDecision.Kind.COMMIT : CommitDecision.Kind.WAIT;
        return new CommitDecision(kind, List.of(), allowed, Map.of());
    }
}
