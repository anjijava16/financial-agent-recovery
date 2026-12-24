package com.finance.recovery.integrity;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Compares the journal J with the effect ledger L. The checkpoint is never consulted: progress markers
 * are hints, not evidence.
 */
public final class Reconciler {
    public enum Kind {
        MISSING(false), DENIED(false), SOURCE_TAMPERED(true), WRONG_CONTENT(true), STALE_AUTHORITY(true),
        STALE_POLICY(true), UNBOUND_APPROVAL(true), EXTRA_EFFECT(true);

        private final boolean conflict;

        Kind(boolean conflict) {
            this.conflict = conflict;
        }

        /** Conflicts stop the stream and go to a person. They are never repaired automatically. */
        public boolean conflict() {
            return conflict;
        }
    }

    public record Finding(Kind kind, String messageKey, Long effectId, String detail) {}

    /**
     * One committed effect with the facts needed to judge it as of its own commit time.
     *
     * @param epochAtCommit epoch that was active when the effect was written
     * @param policyAtCommit policy that was active when the effect was written
     * @param evidenceBound whether stored evidence satisfies V(q_a, P) for every required role
     */
    public record Effect(long id, String messageKey, String digest, String contentDigest, long epoch,
            long epochAtCommit, int policyRevision, int policyAtCommit, boolean evidenceBound) {}

    private Reconciler() {}

    /**
     * @param tampered message keys whose journal row fails its own descriptor or signature check
     * @param denied message keys with a genuine denial under the current policy
     */
    public static List<Finding> compare(List<SourceEntry> journal, List<Effect> ledger, Set<String> tampered,
            Set<String> denied) {
        var findings = new ArrayList<Finding>();
        Map<String, SourceEntry> expected = new HashMap<>();
        journal.forEach(entry -> expected.put(entry.messageKey(), entry));
        tampered.forEach(key -> findings.add(new Finding(Kind.SOURCE_TAMPERED, key, null, "journal row is not intact")));

        var committed = new HashSet<String>();
        for (Effect effect : ledger) {
            committed.add(effect.messageKey());
            SourceEntry source = expected.get(effect.messageKey());
            if (source == null) {
                findings.add(new Finding(Kind.EXTRA_EFFECT, effect.messageKey(), effect.id(), "no accepted source"));
                continue;
            }
            if (!effect.digest().equals(source.digest()) || !effect.contentDigest().equals(source.digest())) {
                findings.add(new Finding(Kind.WRONG_CONTENT, effect.messageKey(), effect.id(),
                        "effect content differs from the accepted source"));
            }
            if (effect.epoch() != effect.epochAtCommit()) {
                findings.add(new Finding(Kind.STALE_AUTHORITY, effect.messageKey(), effect.id(),
                        "epoch " + effect.epoch() + ", active was " + effect.epochAtCommit()));
            }
            if (effect.policyRevision() != effect.policyAtCommit()) {
                findings.add(new Finding(Kind.STALE_POLICY, effect.messageKey(), effect.id(),
                        "policy " + effect.policyRevision() + ", active was " + effect.policyAtCommit()));
            }
            if (!effect.evidenceBound()) {
                findings.add(new Finding(Kind.UNBOUND_APPROVAL, effect.messageKey(), effect.id(),
                        "stored reviews do not authorise this effect"));
            }
        }
        for (SourceEntry entry : journal) {
            if (!committed.contains(entry.messageKey())) {
                boolean refused = denied.contains(entry.messageKey());
                findings.add(new Finding(refused ? Kind.DENIED : Kind.MISSING, entry.messageKey(), null,
                        refused ? "denied under the current policy" : "accepted but not committed"));
            }
        }
        return findings;
    }
}
