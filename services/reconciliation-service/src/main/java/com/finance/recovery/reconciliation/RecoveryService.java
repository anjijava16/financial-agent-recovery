package com.finance.recovery.reconciliation;

import com.finance.recovery.AvroContracts;
import com.finance.recovery.Topics;
import com.finance.recovery.integrity.Canonical;
import com.finance.recovery.integrity.JournalStore;
import com.finance.recovery.integrity.Payload;
import com.finance.recovery.integrity.Proposal;
import com.finance.recovery.integrity.Reconciler;
import com.finance.recovery.integrity.Reconciler.Finding;
import com.finance.recovery.integrity.Reconciler.Kind;
import com.finance.recovery.integrity.Review;
import com.finance.recovery.integrity.ReviewBinding;
import com.finance.recovery.integrity.SourceEntry;
import com.finance.recovery.outbox.OutboxStore;
import java.security.PublicKey;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.avro.generic.GenericData;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/** Finds missing or wrong effects, asks for repairs, and stops the stream when a person must decide. */
public class RecoveryService {
    public record Settings(boolean enabled, Duration grace, Duration repairInterval, int maxAttempts,
            List<String> requiredRoles) {}

    public record Report(String stream, long throughSequence, boolean complete, boolean halted, List<Finding> findings,
            List<String> repairsRequested) {}

    public record OpenException(long id, String stream, String messageKey, Long effectId, String kind, String detail,
            String status, String resolution, String resolvedBy, Instant openedAt) {}

    public enum Resolution {
        /** The existing effect stands. The decision is recorded and the finding is no longer raised. */
        ACCEPT_AS_IS,
        /** The effect is marked superseded and the source message is processed again. */
        COMPENSATE
    }

    private record Attempt(int number, long epoch, int policy, boolean due) {}

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final JournalStore journal;
    private final ReviewBinding binding;
    private final PublicKey intakeKey;
    private final OutboxStore outbox;
    private final Settings settings;

    public RecoveryService(JdbcTemplate jdbc, TransactionTemplate tx, ReviewBinding binding, PublicKey intakeKey,
            OutboxStore outbox, Settings settings) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.journal = new JournalStore(jdbc);
        this.binding = binding;
        this.intakeKey = intakeKey;
        this.outbox = outbox;
        this.settings = settings;
    }

    public List<String> streams() {
        return jdbc.queryForList("SELECT stream FROM stream_ownership ORDER BY stream", String.class);
    }

    /** Read-only comparison of the whole accepted interval, without the grace period. */
    public Report report(String stream) {
        return tx.execute(status -> examine(stream, Duration.ZERO, false));
    }

    public Report reconcile(String stream) {
        return tx.execute(status -> {
            jdbc.queryForObject("SELECT pg_advisory_xact_lock(hashtext(?))::text", String.class, "reconcile|" + stream);
            return examine(stream, settings.grace(), settings.enabled());
        });
    }

    private Report examine(String stream, Duration grace, boolean act) {
        // Recent messages may still be with the agents, so they are left out of the interval when acting.
        Long through = jdbc.queryForObject("SELECT coalesce(max(sequence), 0) FROM source_journal WHERE stream = ?"
                + " AND accepted_at <= clock_timestamp() - make_interval(secs => ?)", Long.class, stream,
                (double) grace.toSeconds());
        List<SourceEntry> entries = journal.range(stream, 1, through);
        var tampered = new HashSet<String>();
        entries.stream().filter(e -> !e.intact(intakeKey)).forEach(e -> tampered.add(e.messageKey()));
        List<Finding> findings = new ArrayList<>(Reconciler.compare(entries, effects(stream, through), tampered,
                denied(stream)));
        findings.removeAll(accepted(findings));

        boolean conflict = findings.stream().anyMatch(f -> f.kind().conflict());
        var repairs = new ArrayList<String>();
        if (act) {
            findings.stream().filter(f -> f.kind().conflict()).forEach(f -> open(stream, f.kind().name(), f));
            if (!conflict && !halted(stream)) {
                Map<String, SourceEntry> byKey = new HashMap<>();
                entries.forEach(e -> byKey.put(e.messageKey(), e));
                findings.stream().filter(f -> f.kind() == Kind.MISSING)
                        .filter(f -> repair(byKey.get(f.messageKey()), f)).forEach(f -> repairs.add(f.messageKey()));
            }
        }
        return new Report(stream, through, findings.isEmpty(), halted(stream), findings, repairs);
    }

    private boolean halted(String stream) {
        return Boolean.TRUE.equals(jdbc.queryForObject(
                "SELECT coalesce(bool_or(halted), false) FROM stream_ownership WHERE stream = ?", Boolean.class, stream));
    }

    private List<Reconciler.Effect> effects(String stream, long through) {
        return jdbc.query("SELECT e.id, e.stream, e.sequence, e.message_key, e.debtor_ref, e.creditor_ref,"
                        + " e.amount_minor, e.currency, e.lifecycle, e.digest, e.epoch, e.policy_revision,"
                        + " (SELECT h.epoch FROM epoch_history h WHERE h.stream = e.stream"
                        + "   AND h.started_at <= e.committed_at ORDER BY h.epoch DESC LIMIT 1),"
                        + " (SELECT p.revision FROM policy_history p WHERE p.activated_at <= e.committed_at"
                        + "   ORDER BY p.id DESC LIMIT 1), i.payload"
                        + " FROM effect_ledger e LEFT JOIN proposal_inbox i ON i.event_id = e.proposal_event_id"
                        // An effect without a journal entry is reported whatever sequence it claims.
                        + " WHERE e.stream = ? AND e.superseded_by IS NULL AND (e.sequence <= ? OR NOT EXISTS"
                        + "   (SELECT 1 FROM source_journal s WHERE s.message_key = e.message_key))",
                (rs, n) -> effect(rs), stream, through);
    }

    private Reconciler.Effect effect(ResultSet rs) throws SQLException {
        var payload = new Payload(rs.getString(5), rs.getString(6), rs.getLong(7), rs.getString(8), rs.getString(9));
        String content = Canonical.digest(rs.getString(2), rs.getLong(3), rs.getString(4), payload);
        return new Reconciler.Effect(rs.getLong(1), rs.getString(4), rs.getString(10), content, rs.getLong(11),
                rs.getLong(13), rs.getInt(12), rs.getInt(14), evidenceBound(rs.getLong(1), rs.getBytes(15), rs.getInt(12)));
    }

    /** Evaluates V(q_a, P) again from the stored evidence instead of trusting the gateway's verdict. */
    private boolean evidenceBound(long effectId, byte[] proposalPayload, int policyRevision) {
        if (proposalPayload == null) {
            return false;
        }
        Proposal p = Proposal.from(AvroContracts.decode(AvroContracts.schema("message.proposed.v1"), proposalPayload));
        List<Review> reviews = jdbc.query("SELECT r.payload FROM effect_evidence x JOIN review_inbox r"
                        + " ON r.event_id = x.review_event_id WHERE x.effect_id = ?",
                (rs, n) -> Review.from(AvroContracts.decode(AvroContracts.schema("message.reviewed.v1"), rs.getBytes(1))),
                effectId);
        var roles = new HashSet<String>();
        for (Review q : reviews) {
            if ("ALLOW".equals(q.decision()) && binding.violation(q, p, policyRevision).isEmpty()) {
                roles.add(q.role());
            }
        }
        return binding.authentic(p) && roles.containsAll(settings.requiredRoles());
    }

    /** A genuine denial stands until the policy changes or a named person asks for reassessment. */
    private Set<String> denied(String stream) {
        return new HashSet<>(jdbc.queryForList("SELECT p.message_key FROM (SELECT DISTINCT ON (message_key) *"
                + "   FROM proposal_inbox WHERE stream = ? AND status <> 'WAITING' ORDER BY message_key, decided_at DESC) p"
                + " WHERE p.status = 'DENIED' AND p.policy_revision = (SELECT revision FROM active_policy)"
                + " AND NOT EXISTS (SELECT 1 FROM reassessment a WHERE a.message_key = p.message_key"
                + "   AND a.requested_at > p.decided_at)", String.class, stream));
    }

    private List<Finding> accepted(List<Finding> findings) {
        return findings.stream().filter(f -> f.kind().conflict()).filter(f -> Boolean.TRUE.equals(jdbc.queryForObject(
                "SELECT EXISTS (SELECT 1 FROM recovery_exception WHERE message_key = ? AND kind = ?"
                        + " AND effect_id IS NOT DISTINCT FROM ?::bigint AND resolution = 'ACCEPT_AS_IS')",
                Boolean.class, f.messageKey(), f.kind().name(), f.effectId()))).toList();
    }

    private boolean repair(SourceEntry entry, Finding finding) {
        long epoch = jdbc.queryForObject("SELECT epoch FROM stream_ownership WHERE stream = ?", Long.class,
                entry.stream());
        int policy = jdbc.queryForObject("SELECT revision FROM active_policy", Integer.class);
        List<Attempt> last = jdbc.query("SELECT attempt, epoch, policy_revision,"
                        + " requested_at < clock_timestamp() - make_interval(secs => ?) FROM repair_request"
                        + " WHERE message_key = ? ORDER BY attempt DESC LIMIT 1",
                (rs, n) -> new Attempt(rs.getInt(1), rs.getLong(2), rs.getInt(3), rs.getBoolean(4)),
                (double) settings.repairInterval().toSeconds(), entry.messageKey());
        int next = last.isEmpty() ? 2 : last.get(0).number() + 1;
        if (!last.isEmpty()) {
            Attempt a = last.get(0);
            // Old attempts are fenced after a takeover or policy change, so there is no point in waiting for them.
            if (!a.due() && a.epoch() == epoch && a.policy() == policy) {
                return false;
            }
            // A takeover or policy change starts a fresh budget: those retries are not failures of this message.
            Integer used = jdbc.queryForObject("SELECT count(*) FROM repair_request WHERE message_key = ? AND epoch = ?"
                    + " AND policy_revision = ? AND requested_at > coalesce((SELECT max(requested_at) FROM reassessment"
                    + " WHERE message_key = ?), '-infinity')", Integer.class, entry.messageKey(), epoch, policy,
                    entry.messageKey());
            if (used >= settings.maxAttempts()) {
                open(entry.stream(), "REPAIR_EXHAUSTED",
                        new Finding(finding.kind(), entry.messageKey(), null, used + " repair attempts failed"));
                return false;
            }
        }
        jdbc.update("INSERT INTO repair_request(message_key, attempt, epoch, policy_revision) VALUES (?,?,?,?)",
                entry.messageKey(), next, epoch, policy);
        outbox.append(Topics.ACCEPTED, entry.stream(), "message.accepted.v1",
                JournalStore.acceptedEvent(entry, next, policy, epoch, "reconciliation|" + (next - 1)), null);
        return true;
    }

    private void open(String stream, String kind, Finding finding) {
        List<Long> created = jdbc.queryForList("INSERT INTO recovery_exception(stream, message_key, effect_id, kind,"
                        + " detail) VALUES (?,?,?,?,?) ON CONFLICT (message_key, effect_id, kind) DO UPDATE SET status = 'OPEN',"
                        + " resolution = NULL, resolved_by = NULL, resolved_at = NULL, opened_at = clock_timestamp()"
                        // Exhausted repairs may fail again after a reassessment. Settled conflicts stay settled.
                        + " WHERE recovery_exception.kind = 'REPAIR_EXHAUSTED' AND recovery_exception.status = 'RESOLVED'"
                        + " AND EXISTS (SELECT 1 FROM reassessment a WHERE a.message_key = recovery_exception.message_key"
                        + " AND a.requested_at > recovery_exception.resolved_at) RETURNING id", Long.class,
                stream, finding.messageKey(), finding.effectId(), kind, finding.detail());
        jdbc.update("UPDATE stream_ownership SET halted = true WHERE stream = ? AND NOT halted"
                + " AND EXISTS (SELECT 1 FROM recovery_exception WHERE stream = ? AND status = 'OPEN'"
                    + " AND kind <> 'REPAIR_EXHAUSTED')", stream, stream);
        if (created.isEmpty()) {
            return;
        }
        var event = new GenericData.Record(AvroContracts.schema("message.exception.v1"));
        event.put("eventId", UUID.randomUUID().toString());
        event.put("exceptionId", created.get(0));
        event.put("stream", stream);
        event.put("messageKey", finding.messageKey());
        event.put("kind", kind);
        event.put("detail", finding.detail());
        event.put("occurredAt", System.currentTimeMillis());
        outbox.append(Topics.EXCEPTION, stream, "message.exception.v1", event, null);
    }

    public List<OpenException> exceptions(boolean openOnly) {
        return jdbc.query("SELECT id, stream, message_key, effect_id, kind, detail, status, resolution, resolved_by,"
                        + " opened_at FROM recovery_exception WHERE NOT ? OR status = 'OPEN' ORDER BY id DESC LIMIT 500",
                (rs, n) -> new OpenException(rs.getLong(1), rs.getString(2), rs.getString(3),
                        rs.getObject(4) == null ? null : rs.getLong(4), rs.getString(5), rs.getString(6), rs.getString(7),
                        rs.getString(8), rs.getString(9), rs.getTimestamp(10).toInstant()), openOnly);
    }

    /** Records who decided what. The stream resumes once no exception is open. False if already resolved. */
    public boolean resolve(long id, Resolution resolution, String person, String note) {
        return Boolean.TRUE.equals(tx.execute(status -> {
            List<OpenException> found = exceptionsById(id);
            if (found.isEmpty()) {
                return false;
            }
            OpenException e = found.get(0);
            if (resolution == Resolution.COMPENSATE && e.effectId() == null) {
                throw new IllegalArgumentException("This exception has no effect to compensate");
            }
            jdbc.update("UPDATE recovery_exception SET status = 'RESOLVED', resolution = ?, resolved_by = ?, note = ?,"
                    + " resolved_at = clock_timestamp() WHERE id = ?", resolution.name(), person, note, id);
            if (resolution == Resolution.COMPENSATE) {
                jdbc.update("UPDATE effect_ledger SET superseded_by = ? WHERE id = ? AND superseded_by IS NULL",
                        id, e.effectId());
                // Other findings about the same effect are settled by the same decision.
                jdbc.update("UPDATE recovery_exception SET status = 'RESOLVED', resolution = 'COMPENSATE',"
                        + " resolved_by = ?, note = ?, resolved_at = clock_timestamp() WHERE effect_id = ?"
                        + " AND status = 'OPEN'", person, "settled by exception " + id, e.effectId());
            }
            jdbc.update("UPDATE stream_ownership SET halted = false WHERE stream = ? AND NOT EXISTS"
                    + " (SELECT 1 FROM recovery_exception WHERE stream = ? AND status = 'OPEN'"
                    + " AND kind <> 'REPAIR_EXHAUSTED')", e.stream(), e.stream());
            return true;
        }));
    }

    private List<OpenException> exceptionsById(long id) {
        return jdbc.query("SELECT id, stream, message_key, effect_id, kind, detail, status, opened_at"
                        + " FROM recovery_exception WHERE id = ? AND status = 'OPEN' FOR UPDATE",
                (rs, n) -> new OpenException(rs.getLong(1), rs.getString(2), rs.getString(3),
                        rs.getObject(4) == null ? null : rs.getLong(4), rs.getString(5), rs.getString(6), rs.getString(7),
                        null, null, rs.getTimestamp(8).toInstant()), id);
    }

    public void reassess(String messageKey, String person, String reason) {
        if (journal.find(messageKey) == null) {
            throw new IllegalArgumentException("Unknown message " + messageKey);
        }
        jdbc.update("INSERT INTO reassessment(message_key, requested_by, reason) VALUES (?,?,?)",
                messageKey, person, reason);
    }

    /** Waits for running commits, so every effect belongs clearly to one policy revision. */
    public void activatePolicy(int revision, String person) {
        tx.execute(status -> {
            int current = jdbc.queryForObject("SELECT revision FROM active_policy FOR UPDATE", Integer.class);
            if (current == revision) {
                return null;
            }
            jdbc.update("UPDATE active_policy SET revision = ?", revision);
            jdbc.update("INSERT INTO policy_history(revision, activated_by) VALUES (?,?)", revision, person);
            return null;
        });
    }
}
