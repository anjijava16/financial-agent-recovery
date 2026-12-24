package com.finance.recovery.gateway;

import com.finance.recovery.integrity.NotStreamOwner;
import java.time.Duration;
import java.util.List;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Durable stream ownership. A takeover raises the epoch, which fences everything the previous owner
 * proposed. The lease only decides when a takeover may start; safety comes from {@link #lockForCommit}.
 */
public class OwnershipStore {
    public record Current(long epoch, boolean halted) {}

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final String instance;
    private final Duration lease;

    public OwnershipStore(JdbcTemplate jdbc, TransactionTemplate tx, String instance, Duration lease) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.instance = instance;
        this.lease = lease;
    }

    public String instance() {
        return instance;
    }

    /** Takes a free or expired stream. Does nothing when this instance already owns it. */
    public void ensureOwned(String stream) {
        Boolean mine = jdbc.queryForObject("SELECT coalesce(bool_or(owner = ?), false) FROM stream_ownership"
                + " WHERE stream = ?", Boolean.class, instance, stream);
        if (Boolean.TRUE.equals(mine)) {
            return; // only a hint: lockForCommit decides
        }
        tx.execute(status -> {
            // The row lock comes first, so history timestamps are ordered after all commits of the old epoch.
            List<String> takeover = jdbc.query("SELECT CASE WHEN owner = ? THEN 'OWNED' WHEN owner IS NULL THEN 'FREE'"
                            + " WHEN lease_until < clock_timestamp() THEN 'EXPIRED' ELSE 'HELD' END"
                            + " FROM stream_ownership WHERE stream = ? FOR UPDATE",
                    (rs, n) -> rs.getString(1), instance, stream);
            if (takeover.isEmpty()) {
                throw new IllegalArgumentException("Unknown stream " + stream);
            }
            switch (takeover.get(0)) {
                case "FREE" -> claim(stream, 0);
                case "EXPIRED" -> {
                    claim(stream, 1);
                    jdbc.update("INSERT INTO epoch_history(stream, epoch, owner)"
                            + " SELECT stream, epoch, owner FROM stream_ownership WHERE stream = ?", stream);
                }
                case "HELD" -> throw new NotStreamOwner(stream);
                default -> { }
            }
            return null;
        });
    }

    private void claim(String stream, int epochStep) {
        jdbc.update("UPDATE stream_ownership SET owner = ?, epoch = epoch + ?,"
                + " lease_until = clock_timestamp() + make_interval(secs => ?) WHERE stream = ?",
                instance, epochStep, (double) lease.toSeconds(), stream);
    }

    /**
     * Shared lock held until the surrounding transaction ends. A takeover needs the exclusive lock, so the
     * epoch checked here is still the active one when the effect becomes durable.
     */
    public Current lockForCommit(String stream) {
        List<Current> owned = jdbc.query("SELECT epoch, halted FROM stream_ownership WHERE stream = ? AND owner = ?"
                + " FOR SHARE", (rs, n) -> new Current(rs.getLong(1), rs.getBoolean(2)), stream, instance);
        if (owned.isEmpty()) {
            throw new NotStreamOwner(stream);
        }
        return owned.get(0);
    }

    public int renewAll() {
        return jdbc.update("UPDATE stream_ownership SET lease_until = clock_timestamp() + make_interval(secs => ?)"
                + " WHERE owner = ?", (double) lease.toSeconds(), instance);
    }

    /** On clean shutdown the lease ends now. The next owner still raises the epoch. */
    public int release() {
        return jdbc.update("UPDATE stream_ownership SET lease_until = clock_timestamp() WHERE owner = ?", instance);
    }
}
