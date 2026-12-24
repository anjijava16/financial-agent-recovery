package com.finance.recovery.gateway;

import com.finance.recovery.AvroContracts;
import com.finance.recovery.Topics;
import com.finance.recovery.integrity.CommitDecision;
import com.finance.recovery.integrity.CommitPolicy;
import com.finance.recovery.integrity.JournalStore;
import com.finance.recovery.integrity.Payload;
import com.finance.recovery.integrity.Proposal;
import com.finance.recovery.integrity.Review;
import com.finance.recovery.outbox.OutboxStore;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The only component that writes effects. Ownership, policy, source and evidence are all checked in the
 * transaction that inserts the effect.
 */
public class CommitService {
    private record Waiting(Proposal proposal, String traceparent) {}

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final OwnershipStore ownership;
    private final JournalStore journal;
    private final CommitPolicy policy;
    private final OutboxStore outbox;

    public CommitService(JdbcTemplate jdbc, TransactionTemplate tx, OwnershipStore ownership, CommitPolicy policy,
            OutboxStore outbox) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.ownership = ownership;
        this.journal = new JournalStore(jdbc);
        this.policy = policy;
        this.outbox = outbox;
    }

    public void onProposal(GenericRecord event, String traceparent) {
        Proposal p = Proposal.from(event);
        ownership.ensureOwned(p.stream());
        tx.execute(status -> {
            lockKey(p.messageKey());
            int inserted = jdbc.update("INSERT INTO proposal_inbox(event_id, stream, message_key, policy_revision,"
                            + " payload, traceparent) VALUES (?,?,?,?,?,?) ON CONFLICT DO NOTHING",
                    p.eventId(), p.stream(), p.messageKey(), p.policyRevision(), AvroContracts.encode(event), traceparent);
            if (inserted == 1) {
                decideWaiting(p.messageKey());
            }
            return null;
        });
    }

    public void onReview(GenericRecord event) {
        Review q = Review.from(event);
        ownership.ensureOwned(event.get("stream").toString());
        tx.execute(status -> {
            lockKey(q.messageKey());
            int inserted = jdbc.update("INSERT INTO review_inbox(event_id, message_key, payload) VALUES (?,?,?)"
                    + " ON CONFLICT DO NOTHING", q.eventId(), q.messageKey(), AvroContracts.encode(event));
            if (inserted == 1) {
                decideWaiting(q.messageKey());
            }
            return null;
        });
    }

    /** Serialises a proposal and its reviews, which arrive on different topics and threads. */
    private void lockKey(String messageKey) {
        jdbc.queryForObject("SELECT pg_advisory_xact_lock(hashtext(?))::text", String.class, "key|" + messageKey);
    }

    private void decideWaiting(String messageKey) {
        List<Waiting> waiting = jdbc.query("SELECT payload, traceparent FROM proposal_inbox WHERE message_key = ?"
                        + " AND status = 'WAITING' ORDER BY received_at",
                (rs, n) -> new Waiting(Proposal.from(decode("message.proposed.v1", rs.getBytes(1))), rs.getString(2)),
                messageKey);
        if (waiting.isEmpty()) {
            return;
        }
        List<Review> reviews = jdbc.query("SELECT payload FROM review_inbox WHERE message_key = ? ORDER BY received_at",
                (rs, n) -> Review.from(decode("message.reviewed.v1", rs.getBytes(1))), messageKey);
        for (Waiting item : waiting) {
            decide(item.proposal(), reviews, item.traceparent());
        }
    }

    private void decide(Proposal p, List<Review> reviews, String traceparent) {
        OwnershipStore.Current current = ownership.lockForCommit(p.stream());
        int activePolicy = jdbc.queryForObject("SELECT revision FROM active_policy FOR SHARE", Integer.class);
        if (current.halted()) {
            finish(p, "REJECTED", List.of("STREAM_HALTED"), current.epoch(), activePolicy, traceparent);
            return;
        }
        CommitDecision decision = policy.decide(p, reviews, journal.find(p.messageKey()), current.epoch(), activePolicy);
        decision.rejectedEvidence().forEach((reviewId, reason) -> jdbc.update(
                "INSERT INTO evidence_rejection(review_event_id, proposal_event_id, reason) VALUES (?,?,?)"
                        + " ON CONFLICT DO NOTHING", reviewId, p.eventId(), reason));
        switch (decision.kind()) {
            case WAIT -> { }
            case REJECTED -> finish(p, "REJECTED", decision.reasons(), current.epoch(), activePolicy, traceparent);
            case DENIED -> finish(p, "DENIED", decision.reasons(), current.epoch(), activePolicy, traceparent);
            case COMMIT -> {
                List<String> denials = earlierDenials(p, activePolicy);
                if (denials.isEmpty()) {
                    commit(p, decision, current.epoch(), activePolicy, traceparent);
                } else {
                    finish(p, "DENIED", denials, current.epoch(), activePolicy, traceparent);
                }
            }
        }
    }

    /**
     * Valid denials bound to any other attempt for the same message. Without this check a repair could
     * retry a genuine denial until a non-deterministic reviewer happens to approve.
     */
    private List<String> earlierDenials(Proposal p, int activePolicy) {
        return jdbc.query("SELECT r.payload, i.payload FROM review_inbox r JOIN proposal_inbox i"
                        + " ON i.message_key = r.message_key WHERE r.message_key = ? AND i.event_id <> ?"
                        + " AND r.received_at > coalesce((SELECT max(a.requested_at) FROM reassessment a"
                        + "   WHERE a.message_key = r.message_key), '-infinity')",
                (rs, n) -> policy.denial(Review.from(decode("message.reviewed.v1", rs.getBytes(1))),
                        Proposal.from(decode("message.proposed.v1", rs.getBytes(2))), activePolicy),
                p.messageKey(), p.eventId()).stream().flatMap(Optional::stream).distinct()
                .map(role -> "EARLIER_DENIAL:" + role).toList();
    }

    private void commit(Proposal p, CommitDecision decision, long epoch, int activePolicy, String traceparent) {
        List<String> live = jdbc.queryForList(
                "SELECT digest FROM effect_ledger WHERE message_key = ? AND superseded_by IS NULL", String.class,
                p.messageKey());
        if (!live.isEmpty()) {
            // Never overwrite. The same content is a harmless repeat; anything else goes to reconciliation.
            String reason = live.get(0).equals(p.digest()) ? "ALREADY_COMMITTED" : "CONFLICTING_EFFECT";
            finish(p, "REJECTED", List.of(reason), epoch, activePolicy, traceparent);
            return;
        }
        Payload content = p.payload();
        // The proposal's own epoch and policy are stored: with a control switched off, the audit must see them.
        Long effectId = jdbc.queryForObject("INSERT INTO effect_ledger(stream, sequence, message_key,"
                        + " proposal_event_id, debtor_ref, creditor_ref, amount_minor, currency, lifecycle, digest, epoch,"
                        + " policy_revision, writer) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?) RETURNING id", Long.class,
                p.stream(), p.sequence(), p.messageKey(), p.eventId(), content.debtorRef(), content.creditorRef(),
                content.amountMinor(), content.currency(), content.lifecycle(), p.digest(), p.epoch(),
                p.policyRevision(), ownership.instance());
        for (String review : decision.evidence()) {
            jdbc.update("INSERT INTO effect_evidence(effect_id, review_event_id) VALUES (?,?)", effectId, review);
        }
        jdbc.update("INSERT INTO stream_checkpoint(stream, sequence) VALUES (?,?) ON CONFLICT (stream) DO UPDATE"
                + " SET sequence = greatest(stream_checkpoint.sequence, excluded.sequence)", p.stream(), p.sequence());
        finish(p, "COMMITTED", List.of(), epoch, activePolicy, traceparent);
    }

    private void finish(Proposal p, String outcome, List<String> reasons, long epoch, int activePolicy,
            String traceparent) {
        jdbc.update("UPDATE proposal_inbox SET status = ?, reasons = ?, decided_at = clock_timestamp()"
                + " WHERE event_id = ?", outcome, String.join(",", reasons), p.eventId());
        var event = new GenericData.Record(AvroContracts.schema("message.outcome.v1"));
        event.put("eventId", UUID.randomUUID().toString()); // stored once in the outbox, so re-sends keep it
        event.put("proposalEventId", p.eventId());
        event.put("stream", p.stream());
        event.put("sequence", p.sequence());
        event.put("messageKey", p.messageKey());
        event.put("outcome", outcome);
        event.put("reasons", reasons);
        event.put("epoch", epoch);
        event.put("policyRevision", activePolicy);
        event.put("occurredAt", System.currentTimeMillis());
        outbox.append(Topics.OUTCOME, p.stream(), "message.outcome.v1", event, traceparent);
    }

    private static GenericRecord decode(String contract, byte[] payload) {
        return AvroContracts.decode(AvroContracts.schema(contract), payload);
    }
}
