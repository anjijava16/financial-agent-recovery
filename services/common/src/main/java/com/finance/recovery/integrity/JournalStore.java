package com.finance.recovery.integrity;

import com.finance.recovery.AvroContracts;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.springframework.jdbc.core.JdbcTemplate;

/** Read access to the source journal, and the event that asks the agents to process an entry. */
public final class JournalStore {
    private static final String COLUMNS = "SELECT stream, sequence, message_key, debtor_ref, creditor_ref, amount_minor,"
            + " currency, lifecycle, digest, manifest_signature FROM source_journal ";

    private final JdbcTemplate jdbc;

    public JournalStore(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public SourceEntry find(String messageKey) {
        List<SourceEntry> found = jdbc.query(COLUMNS + "WHERE message_key = ?", (rs, n) -> map(rs), messageKey);
        return found.isEmpty() ? null : found.get(0);
    }

    public List<SourceEntry> range(String stream, long from, long to) {
        return jdbc.query(COLUMNS + "WHERE stream = ? AND sequence BETWEEN ? AND ? ORDER BY sequence",
                (rs, n) -> map(rs), stream, from, to);
    }

    public static GenericRecord acceptedEvent(SourceEntry entry, int attempt, int policyRevision, long epoch,
            String causationId) {
        var event = new GenericData.Record(AvroContracts.schema("message.accepted.v1"));
        String id = entry.messageKey() + "|" + attempt;
        event.put("eventId", stableId("accepted|" + id));
        event.put("taskId", stableId("task|" + id));
        event.put("attempt", attempt);
        event.put("stream", entry.stream());
        event.put("sequence", entry.sequence());
        event.put("messageKey", entry.messageKey());
        entry.payload().writeTo(event);
        event.put("digest", entry.digest());
        event.put("policyRevision", policyRevision);
        event.put("epoch", epoch);
        event.put("causationId", causationId);
        event.put("occurredAt", System.currentTimeMillis());
        return event;
    }

    public static String stableId(String name) {
        return UUID.nameUUIDFromBytes(name.getBytes(StandardCharsets.UTF_8)).toString();
    }

    private static SourceEntry map(ResultSet rs) throws SQLException {
        return new SourceEntry(rs.getString(1), rs.getLong(2), rs.getString(3),
                new Payload(rs.getString(4), rs.getString(5), rs.getLong(6), rs.getString(7), rs.getString(8)),
                rs.getString(9), rs.getString(10));
    }
}
