package com.finance.recovery.outbox;

import com.finance.recovery.AvroContracts;
import java.util.List;
import org.apache.avro.generic.GenericRecord;
import org.springframework.jdbc.core.JdbcTemplate;

/** Transactional outbox. {@link #append} must run in the same transaction as the state change. */
public class OutboxStore {
    public record Message(long id, String topic, String key, String contract, byte[] payload, String traceparent) {}

    private final JdbcTemplate jdbc;
    private final String table;

    /** Each service owns its outbox table, so database grants can keep their events apart. */
    public OutboxStore(JdbcTemplate jdbc, String table) {
        if (!table.matches("[a-z_]+")) {
            throw new IllegalArgumentException("Invalid table name");
        }
        this.jdbc = jdbc;
        this.table = table;
    }

    public void append(String topic, String key, String contract, GenericRecord event, String traceparent) {
        jdbc.update("INSERT INTO " + table + "(topic, message_key, contract, payload, traceparent) VALUES (?,?,?,?,?)",
                topic, key, contract, AvroContracts.encode(event), traceparent);
    }

    /** Oldest unsent rows. One relay at a time, so per-key order survives several instances. */
    public List<Message> lockBatch(int limit) {
        Boolean leader = jdbc.queryForObject("SELECT pg_try_advisory_xact_lock(hashtext(?))", Boolean.class, table);
        if (!Boolean.TRUE.equals(leader)) {
            return List.of();
        }
        return jdbc.query("SELECT id, topic, message_key, contract, payload, traceparent FROM " + table
                        + " WHERE sent_at IS NULL ORDER BY id LIMIT ?",
                (rs, n) -> new Message(rs.getLong(1), rs.getString(2), rs.getString(3), rs.getString(4),
                        rs.getBytes(5), rs.getString(6)), limit);
    }

    public void markSent(List<Message> batch) {
        jdbc.batchUpdate("UPDATE " + table + " SET sent_at = now() WHERE id = ?",
                batch.stream().map(m -> new Object[] {m.id()}).toList());
    }

    public int purge(int olderThanDays) {
        return jdbc.update("DELETE FROM " + table + " WHERE sent_at < now() - make_interval(days => ?)", olderThanDays);
    }
}
