package com.finance.recovery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.finance.recovery.gateway.CommitService;
import com.finance.recovery.gateway.OwnershipStore;
import com.finance.recovery.intake.IntakeService;
import com.finance.recovery.integrity.Actors;
import com.finance.recovery.integrity.CommitPolicy;
import com.finance.recovery.integrity.Controls;
import com.finance.recovery.integrity.Ed25519;
import com.finance.recovery.integrity.NotStreamOwner;
import com.finance.recovery.integrity.Payload;
import com.finance.recovery.integrity.Proposal;
import com.finance.recovery.integrity.Reconciler.Kind;
import com.finance.recovery.integrity.Review;
import com.finance.recovery.integrity.ReviewBinding;
import com.finance.recovery.integrity.SourceEntry;
import com.finance.recovery.outbox.OutboxStore;
import com.finance.recovery.reconciliation.RecoveryService;
import com.finance.recovery.reconciliation.RecoveryService.Resolution;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.time.Duration;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * All three services against a disposable PostgreSQL database, each under its own restricted role.
 * Set TEST_DB_URL (a superuser URL) to enable.
 */
@EnabledIfEnvironmentVariable(named = "TEST_DB_URL", matches = "jdbc:.+")
class RecoveryDbTest {
    private static final Payload PAYLOAD = new Payload("ACCT-1", "ACCT-2", 12_345, "USD", "INSTRUCTED");
    private static final Duration LEASE = Duration.ofMinutes(5);
    private static final List<String> ROLES = List.of("VALIDATION", "RISK");
    private static final Map<String, KeyPair> KEYS = Map.of("planner", pair(), "validation", pair(), "risk", pair());
    private static final KeyPair INTAKE = pair();

    private JdbcTemplate admin;
    private IntakeService intake;
    private CommitService gateway;

    private record Db(JdbcTemplate jdbc, TransactionTemplate tx) {}

    @BeforeEach
    void setUp() throws Exception {
        admin = new JdbcTemplate(new DriverManagerDataSource(System.getenv("TEST_DB_URL")));
        admin.execute("DROP SCHEMA public CASCADE");
        admin.execute("CREATE SCHEMA public");
        for (String role : List.of("intake", "gateway", "reconciler", "analyst")) {
            admin.execute("DO $$ BEGIN CREATE ROLE " + role + "; EXCEPTION WHEN duplicate_object THEN NULL; END $$");
        }
        Path root = Path.of("").toAbsolutePath();
        while (!Files.exists(root.resolve("deploy/db"))) {
            root = root.getParent();
        }
        admin.execute(Files.readString(root.resolve("deploy/db/V1__ledger.sql")));
        admin.execute(Files.readString(root.resolve("deploy/db/V2__least_privilege.sql")));
        Db db = as("intake");
        intake = new IntakeService(db.jdbc(), db.tx(), new OutboxStore(db.jdbc(), "intake_outbox"), INTAKE.getPrivate());
        gateway = gateway("g1", LEASE, "1111");
    }

    // ---- commit rule -------------------------------------------------------------------------------

    @Test
    void commitsOnceWithTwoBoundReviewsAndSurvivesRedelivery() {
        SourceEntry source = accept("m1");
        GenericRecord p = proposal(source, 1, 1);
        gateway.onReview(review(p, "validation", "ALLOW")); // reviews may overtake the proposal
        gateway.onProposal(p, "trace-1");
        assertEquals(0, effects());
        gateway.onReview(review(p, "risk", "ALLOW"));
        gateway.onProposal(p, "trace-1");
        gateway.onReview(review(p, "risk", "ALLOW"));
        assertEquals(1, effects());
        assertEquals(List.of("COMMITTED"), outcomes());
        assertTrue(recovery("1111", 5).report("s").complete());
        assertEquals("trace-1", admin.queryForObject("SELECT traceparent FROM gateway_outbox", String.class));
    }

    @Test
    void anApprovalForAnythingElseIsNotEvidence() {
        SourceEntry source = accept("m1");
        GenericRecord p = proposal(source, 1, 1);
        gateway.onProposal(p, null);
        gateway.onReview(review(p, "validation", "ALLOW"));
        for (var forged : List.of(Map.of("taskId", "other"), Map.of("proposalEventId", "other"),
                Map.of("digest", "0".repeat(64)), Map.of("policyRevision", 9))) {
            gateway.onReview(review(p, "risk", "ALLOW", forged));
        }
        GenericRecord wrongActor = review(p, "validation", "ALLOW", Map.of("role", "RISK"));
        gateway.onReview(wrongActor);
        GenericRecord altered = review(p, "risk", "DENY");
        altered.put("decision", "ALLOW"); // after signing
        gateway.onReview(altered);
        assertEquals(0, effects());
        assertEquals(List.of("UNAUTHENTICATED_REVIEW", "WRONG_DIGEST", "WRONG_POLICY", "WRONG_PROPOSAL", "WRONG_TASK"),
                admin.queryForList("SELECT DISTINCT reason FROM evidence_rejection ORDER BY 1", String.class));
        gateway.onReview(review(p, "risk", "ALLOW"));
        assertEquals(1, effects());
    }

    @Test
    void alteredContentIsRejectedEvenWithApprovals() {
        SourceEntry source = accept("m1");
        GenericRecord p = proposal(source, 1, 1);
        p.put("amountMinor", 999_999L);
        gateway.onProposal(p, null);
        approve(p);
        assertEquals(0, effects());
        assertEquals("SOURCE_MISMATCH", admin.queryForObject("SELECT reasons FROM proposal_inbox", String.class));
    }

    @Test
    void genuineDenialIsNotRetriedUntilSomeoneAsksOrPolicyChanges() {
        SourceEntry source = accept("m1");
        GenericRecord p = proposal(source, 1, 1);
        gateway.onProposal(p, null);
        gateway.onReview(review(p, "validation", "ALLOW"));
        gateway.onReview(review(p, "risk", "DENY"));
        RecoveryService recovery = recovery("1111", 5);
        var report = recovery.reconcile("s");
        assertEquals(Kind.DENIED, report.findings().get(0).kind());
        assertTrue(report.repairsRequested().isEmpty());
        recovery.reassess("m1", "ops@example", "counterparty cleared");
        assertEquals(List.of("m1"), recovery.reconcile("s").repairsRequested());
    }

    @Test
    void repairCannotRetryUntilSomeReviewerSaysYes() {
        SourceEntry source = accept("m1");
        GenericRecord first = proposal(source, 1, 1);
        gateway.onProposal(first, null);
        GenericRecord second = proposal(source, 1, 1); // a repair overlaps the slow first attempt
        gateway.onProposal(second, null);
        gateway.onReview(review(first, "risk", "DENY"));
        approve(second);
        assertEquals(0, effects());
        assertEquals("EARLIER_DENIAL:RISK", admin.queryForObject(
                "SELECT reasons FROM proposal_inbox WHERE event_id = ?", String.class, second.get("eventId")));
        RecoveryService recovery = recovery("1111", 5);
        assertTrue(recovery.reconcile("s").repairsRequested().isEmpty());
        recovery.reassess("m1", "ops@example", "limit raised for this case");
        GenericRecord third = proposal(source, 1, 1);
        gateway.onProposal(third, null);
        approve(third);
        assertEquals(1, effects());
    }

    // ---- fencing -----------------------------------------------------------------------------------

    @Test
    void takeoverFencesTheOldOwnerAndItsProposals() {
        SourceEntry source = accept("m1");
        OwnershipStore old = ownership("old", Duration.ZERO);
        CommitService oldGateway = gateway("old", Duration.ZERO, "1111");
        GenericRecord p = proposal(source, 1, 1);
        oldGateway.onProposal(p, null);
        gateway.onReview(review(p, "validation", "ALLOW")); // g1 takes over: epoch 2
        gateway.onReview(review(p, "risk", "ALLOW"));
        assertEquals(0, effects());
        assertEquals("STALE_EPOCH", admin.queryForObject("SELECT reasons FROM proposal_inbox", String.class));
        assertThrows(NotStreamOwner.class, () -> old.lockForCommit("s"));
        assertThrows(NotStreamOwner.class, () -> old.ensureOwned("s"));

        RecoveryService recovery = recovery("1111", 5);
        assertEquals(List.of("m1"), recovery.reconcile("s").repairsRequested());
        assertTrue(recovery.reconcile("s").repairsRequested().isEmpty(), "a repair in progress is not repeated");
        GenericRecord repaired = proposal(source, 2, 1);
        gateway.onProposal(repaired, null);
        approve(repaired);
        assertTrue(recovery.report("s").complete());
    }

    @Test
    void takeoverWaitsForARunningCommitSoHistoryStaysOrdered() throws Exception {
        accept("m1");
        ownership("g1", LEASE).ensureOwned("s");
        admin.update("UPDATE stream_ownership SET lease_until = clock_timestamp() - interval '1 second'");
        Db db = as("gateway");
        var other = ownership("g2", LEASE);
        var running = new OwnershipStore(db.jdbc(), db.tx(), "g1", LEASE);
        CompletableFuture<Void> takeover = db.tx().execute(status -> {
            assertEquals(1, running.lockForCommit("s").epoch());
            var attempt = CompletableFuture.runAsync(() -> other.ensureOwned("s"));
            assertThrows(java.util.concurrent.TimeoutException.class, () -> attempt.get(500, TimeUnit.MILLISECONDS));
            return attempt;
        });
        takeover.get(10, TimeUnit.SECONDS);
        assertEquals(2L, admin.queryForObject("SELECT epoch FROM stream_ownership", Long.class));
    }

    @Test
    void effectsStayValidAfterLaterLeadershipAndPolicyChanges() {
        GenericRecord p = proposal(accept("m1"), 1, 1);
        gateway.onProposal(p, null);
        approve(p);
        RecoveryService recovery = recovery("1111", 5);
        recovery.activatePolicy(2, "ops@example");
        admin.update("UPDATE stream_ownership SET lease_until = clock_timestamp() - interval '1 second'");
        ownership("g2", LEASE).ensureOwned("s");
        assertTrue(recovery.report("s").complete());
        GenericRecord stale = proposal(accept("m2"), 2, 1);
        gateway("g2", LEASE, "1111").onProposal(stale, null);
        assertEquals("STALE_POLICY",
                admin.queryForObject("SELECT reasons FROM proposal_inbox WHERE message_key = 'm2'", String.class));
    }

    // ---- reconciliation ----------------------------------------------------------------------------

    @Test
    void anAdvancedCheckpointDoesNotHideAGap() {
        accept("m1");
        GenericRecord second = proposal(accept("m2"), 1, 1);
        gateway.onProposal(second, null);
        approve(second);
        assertEquals(2L, admin.queryForObject("SELECT sequence FROM stream_checkpoint", Long.class));
        assertEquals(List.of("m1"), recovery("1111", 5).reconcile("s").repairsRequested());
    }

    @Test
    void conflictHaltsTheStreamAndIsNeverOverwritten() {
        SourceEntry first = accept("m1");
        insertWrongEffect(first);
        RecoveryService recovery = recovery("1111", 5);
        var report = recovery.reconcile("s");
        assertTrue(report.halted());
        assertFalse(report.complete());
        GenericRecord blocked = proposal(accept("m2"), 1, 1);
        gateway.onProposal(blocked, null);
        approve(blocked);
        assertEquals(1, effects());
        assertEquals(1, admin.queryForObject("SELECT count(*) FROM effect_ledger WHERE amount_minor = 1", Integer.class));

        var open = recovery.exceptions(true);
        assertEquals(List.of("UNBOUND_APPROVAL", "WRONG_CONTENT"), open.stream().map(e -> e.kind()).sorted().toList());
        assertTrue(recovery.resolve(open.get(0).id(), Resolution.COMPENSATE, "ops@example", "reversed manually"));
        assertFalse(recovery.resolve(open.get(0).id(), Resolution.COMPENSATE, "ops@example", "again"));
        assertTrue(recovery.exceptions(true).isEmpty());
        assertEquals(List.of("m1", "m2"), recovery.reconcile("s").repairsRequested());
        for (String key : List.of("m1", "m2")) {
            GenericRecord p = proposal(new com.finance.recovery.integrity.JournalStore(admin).find(key), 1, 1);
            gateway.onProposal(p, null);
            approve(p);
        }
        assertTrue(recovery.report("s").complete());
        assertEquals(3, effects(), "the superseded effect is kept as history");
    }

    @Test
    void acceptedConflictIsNotRaisedAgain() {
        insertWrongEffect(accept("m1"));
        RecoveryService recovery = recovery("1111", 5);
        recovery.reconcile("s");
        recovery.exceptions(true).forEach(e -> recovery.resolve(e.id(), Resolution.ACCEPT_AS_IS, "ops@example", "agreed"));
        var report = recovery.reconcile("s");
        assertTrue(report.complete());
        assertFalse(report.halted());
    }

    @Test
    void repairsAreBoundedAndDoNotHaltOtherMessages() {
        accept("m1");
        RecoveryService recovery = recovery("1111", 2);
        recovery.reconcile("s");
        admin.update("UPDATE repair_request SET requested_at = requested_at - interval '1 hour'");
        recovery.reconcile("s");
        admin.update("UPDATE repair_request SET requested_at = requested_at - interval '1 hour'");
        var report = recovery.reconcile("s");
        assertTrue(report.repairsRequested().isEmpty());
        assertFalse(report.halted());
        long id = recovery.exceptions(true).get(0).id();
        assertEquals("REPAIR_EXHAUSTED", recovery.exceptions(true).get(0).kind());
        recovery.resolve(id, Resolution.ACCEPT_AS_IS, "ops@example", "agents were down");
        recovery.reassess("m1", "ops@example", "agents are back");
        assertEquals(List.of("m1"), recovery.reconcile("s").repairsRequested());
    }

    // ---- ablation and privileges -------------------------------------------------------------------

    @Test
    void withoutApprovalBindingAForgedReviewCommitsAndTheAuditFindsIt() {
        SourceEntry source = accept("m1");
        CommitService weak = gateway("g1", LEASE, "1100");
        GenericRecord p = proposal(source, 1, 1);
        weak.onProposal(p, null);
        weak.onReview(review(p, "validation", "ALLOW"));
        weak.onReview(review(p, "risk", "ALLOW", Map.of("taskId", "another-task")));
        assertEquals(1, effects());
        assertEquals(List.of(Kind.UNBOUND_APPROVAL),
                recovery("1110", 5).report("s").findings().stream().map(f -> f.kind()).toList());
    }

    @Test
    void onlyTheGatewayRoleCanWriteEffectsAndNobodyCanRewriteTheJournal() {
        accept("m1");
        String insert = "INSERT INTO effect_ledger(stream, sequence, message_key, proposal_event_id, debtor_ref,"
                + " creditor_ref, amount_minor, currency, lifecycle, digest, epoch, policy_revision, writer)"
                + " VALUES ('s', 1, 'm1', 'p', 'a', 'b', 1, 'USD', 'x', 'd', 1, 1, 'w')";
        for (String role : List.of("intake", "reconciler", "analyst")) {
            assertThrows(DataAccessException.class, () -> as(role).jdbc().update(insert), role);
        }
        for (String role : List.of("intake", "gateway", "reconciler", "analyst")) {
            assertThrows(DataAccessException.class,
                    () -> as(role).jdbc().update("UPDATE source_journal SET amount_minor = 1"), role);
        }
        assertThrows(DataAccessException.class, () -> as("gateway").jdbc().update("DELETE FROM effect_ledger"));
    }

    @Test
    void intakeIsIdempotentAndRefusesKeyReuse() {
        SourceEntry first = accept("m1");
        assertEquals(first, accept("m1"));
        assertEquals(1, admin.queryForObject("SELECT count(*) FROM intake_outbox", Integer.class));
        assertThrows(IntakeService.IdentityConflict.class,
                () -> intake.accept("s", "m1", new Payload("ACCT-1", "ACCT-2", 1, "USD", "INSTRUCTED"), null));
        assertEquals(2, accept("m2").sequence());
    }

    // ---- fixtures ----------------------------------------------------------------------------------

    private static Db as(String role) {
        String url = System.getenv("TEST_DB_URL");
        var source = new DriverManagerDataSource(url + (url.contains("?") ? "&" : "?") + "options=-c%20role=" + role);
        return new Db(new JdbcTemplate(source), new TransactionTemplate(new DataSourceTransactionManager(source)));
    }

    private static OwnershipStore ownership(String instance, Duration lease) {
        Db db = as("gateway");
        return new OwnershipStore(db.jdbc(), db.tx(), instance, lease);
    }

    /** Ownership and commits share one connection and transaction, as they do in the service. */
    private static CommitService gateway(String instance, Duration lease, String controls) {
        Db db = as("gateway");
        var policy = new CommitPolicy(Controls.parse(controls, true), new ReviewBinding(actors()), INTAKE.getPublic(), ROLES);
        return new CommitService(db.jdbc(), db.tx(), new OwnershipStore(db.jdbc(), db.tx(), instance, lease), policy,
                new OutboxStore(db.jdbc(), "gateway_outbox"));
    }

    private static RecoveryService recovery(String controls, int attempts) {
        Db db = as("reconciler");
        return new RecoveryService(db.jdbc(), db.tx(), new ReviewBinding(actors()), INTAKE.getPublic(),
                new OutboxStore(db.jdbc(), "recovery_outbox"),
                new RecoveryService.Settings(Controls.parse(controls, true).reconciliation(), Duration.ZERO,
                        Duration.ofMinutes(5), attempts, ROLES));
    }

    private SourceEntry accept(String key) {
        return intake.accept("s", key, PAYLOAD, null);
    }

    private void approve(GenericRecord p) {
        gateway.onReview(review(p, "validation", "ALLOW"));
        gateway.onReview(review(p, "risk", "ALLOW"));
    }

    private void insertWrongEffect(SourceEntry e) {
        admin.update("INSERT INTO effect_ledger(stream, sequence, message_key, proposal_event_id, debtor_ref,"
                + " creditor_ref, amount_minor, currency, lifecycle, digest, epoch, policy_revision, writer)"
                + " VALUES (?,?,?,'unknown','ACCT-1','ACCT-2',1,'USD','INSTRUCTED',?,1,1,'legacy')",
                e.stream(), e.sequence(), e.messageKey(), e.digest());
    }

    private int effects() {
        return admin.queryForObject("SELECT count(*) FROM effect_ledger", Integer.class);
    }

    private List<String> outcomes() {
        return admin.query("SELECT payload FROM gateway_outbox ORDER BY id", (rs, n) -> AvroContracts.decode(
                AvroContracts.schema("message.outcome.v1"), rs.getBytes(1)).get("outcome").toString());
    }

    private static GenericRecord proposal(SourceEntry s, long epoch, int policy) {
        var e = new GenericData.Record(AvroContracts.schema("message.proposed.v1"));
        e.put("eventId", UUID.randomUUID().toString());
        e.put("taskId", UUID.randomUUID().toString());
        e.put("stream", s.stream());
        e.put("sequence", s.sequence());
        e.put("messageKey", s.messageKey());
        s.payload().writeTo(e);
        e.put("digest", s.digest());
        e.put("policyRevision", policy);
        e.put("epoch", epoch);
        e.put("causationId", "test");
        e.put("actor", "planner");
        e.put("rationale", "test");
        provenance(e);
        e.put("signature", "");
        e.put("signature", Ed25519.sign(KEYS.get("planner").getPrivate(), Proposal.from(e).canonical()));
        return e;
    }

    private static GenericRecord review(GenericRecord p, String actor, String decision) {
        return review(p, actor, decision, Map.of());
    }

    /** Overrides are applied before signing: the reviewer really signed the wrong thing. */
    private static GenericRecord review(GenericRecord p, String actor, String decision, Map<String, ?> overrides) {
        var e = new GenericData.Record(AvroContracts.schema("message.reviewed.v1"));
        for (String field : List.of("taskId", "stream", "messageKey", "digest", "policyRevision")) {
            e.put(field, p.get(field));
        }
        e.put("proposalEventId", p.get("eventId"));
        e.put("eventId", UUID.nameUUIDFromBytes((p.get("eventId") + actor + decision + overrides).getBytes()).toString());
        e.put("role", actor.toUpperCase());
        e.put("actor", actor);
        e.put("decision", decision);
        e.put("summary", "test");
        provenance(e);
        overrides.forEach(e::put);
        e.put("signature", "");
        e.put("signature", Ed25519.sign(KEYS.get(actor).getPrivate(), Review.from(e).canonical()));
        return e;
    }

    private static void provenance(GenericRecord e) {
        e.put("modelId", "none");
        e.put("promptVersion", "test");
        e.put("decisionMode", "SCRIPTED");
        e.put("occurredAt", 0L);
    }

    private static Actors actors() {
        return new Actors(Map.of("planner", "PLANNER:" + raw("planner"), "validation", "VALIDATION:" + raw("validation"),
                "risk", "RISK:" + raw("risk")));
    }

    private static String raw(String actor) {
        byte[] der = KEYS.get(actor).getPublic().getEncoded();
        return Base64.getEncoder().encodeToString(Arrays.copyOfRange(der, der.length - 32, der.length));
    }

    private static KeyPair pair() {
        try {
            return KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
