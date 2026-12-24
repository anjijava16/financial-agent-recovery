package com.finance.recovery.integrity;

import java.util.Optional;

/** The predicate V(q_a, P) without its Allow(q_a) term, which the caller handles separately. */
public final class ReviewBinding {
    private final Actors actors;

    public ReviewBinding(Actors actors) {
        this.actors = actors;
    }

    /** Empty when the review is authentic and bound to exactly this proposal, else a reason code. */
    public Optional<String> violation(Review q, Proposal p, int policyRevision) {
        if (!q.taskId().equals(p.taskId())) {
            return Optional.of("WRONG_TASK");
        }
        if (!q.proposalEventId().equals(p.eventId())) {
            return Optional.of("WRONG_PROPOSAL");
        }
        if (!q.digest().equals(p.digest())) {
            return Optional.of("WRONG_DIGEST");
        }
        if (q.policyRevision() != policyRevision) {
            return Optional.of("WRONG_POLICY");
        }
        if (!actors.authentic(q.actor(), q.role(), q.canonical(), q.signature())) {
            return Optional.of("UNAUTHENTICATED_REVIEW");
        }
        return Optional.empty();
    }

    public boolean authentic(Proposal p) {
        return actors.authentic(p.actor(), Actors.PLANNER, p.canonical(), p.signature());
    }
}
