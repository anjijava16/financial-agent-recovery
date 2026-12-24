package com.finance.recovery.intake;

import com.finance.recovery.Topics;
import com.finance.recovery.integrity.Canonical;
import com.finance.recovery.integrity.Ed25519;
import com.finance.recovery.integrity.JournalStore;
import com.finance.recovery.integrity.Payload;
import com.finance.recovery.integrity.SourceEntry;
import com.finance.recovery.outbox.OutboxStore;
import java.security.PrivateKey;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/** Assigns the sequence, signs the descriptor and journals the message in one transaction. */
public class IntakeService {
    public static class IdentityConflict extends RuntimeException {
        private static final long serialVersionUID = 1L;

        IdentityConflict(String key) {
            super("Message key " + key + " was already accepted with different content");
        }
    }

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final JournalStore journal;
    private final OutboxStore outbox;
    private final PrivateKey signingKey;

    public IntakeService(JdbcTemplate jdbc, TransactionTemplate tx, OutboxStore outbox, PrivateKey signingKey) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.journal = new JournalStore(jdbc);
        this.outbox = outbox;
        this.signingKey = signingKey;
    }

    /** Repeating a request returns the original entry. Reusing a key with other content is an error. */
    public SourceEntry accept(String stream, String messageKey, Payload payload, String traceparent) {
        return tx.execute(status -> {
            jdbc.queryForObject("SELECT pg_advisory_xact_lock(hashtext(?))::text", String.class, "key|" + messageKey);
            SourceEntry existing = journal.find(messageKey);
            if (existing != null) {
                if (existing.stream().equals(stream) && existing.payload().equals(payload)) {
                    return existing;
                }
                throw new IdentityConflict(messageKey);
            }
            int created = jdbc.update("INSERT INTO stream_ownership(stream) VALUES (?) ON CONFLICT DO NOTHING", stream);
            if (created == 1) {
                jdbc.update("INSERT INTO epoch_history(stream, epoch) VALUES (?, 1)", stream);
            }
            long sequence = jdbc.queryForObject("INSERT INTO stream_head(stream, last_sequence) VALUES (?, 1)"
                    + " ON CONFLICT (stream) DO UPDATE SET last_sequence = stream_head.last_sequence + 1"
                    + " RETURNING last_sequence", Long.class, stream);
            String digest = Canonical.digest(stream, sequence, messageKey, payload);
            var entry = new SourceEntry(stream, sequence, messageKey, payload, digest,
                    Ed25519.sign(signingKey, SourceEntry.manifest(digest)));
            jdbc.update("INSERT INTO source_journal(stream, sequence, message_key, debtor_ref, creditor_ref,"
                            + " amount_minor, currency, lifecycle, digest, manifest_signature)"
                            + " VALUES (?,?,?,?,?,?,?,?,?,?)",
                    stream, sequence, messageKey, payload.debtorRef(), payload.creditorRef(), payload.amountMinor(),
                    payload.currency(), payload.lifecycle(), digest, entry.manifestSignature());
            long epoch = jdbc.queryForObject("SELECT epoch FROM stream_ownership WHERE stream = ?", Long.class, stream);
            int policy = jdbc.queryForObject("SELECT revision FROM active_policy", Integer.class);
            outbox.append(Topics.ACCEPTED, stream, "message.accepted.v1",
                    JournalStore.acceptedEvent(entry, 1, policy, epoch, "intake"), traceparent);
            return entry;
        });
    }
}
