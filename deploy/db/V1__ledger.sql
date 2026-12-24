-- Accepted sources. Append only: no service has UPDATE or DELETE on this table (see V2).
CREATE TABLE source_journal (
    stream             text        NOT NULL,
    sequence           bigint      NOT NULL CHECK (sequence > 0),
    message_key        text        NOT NULL UNIQUE,
    debtor_ref         text        NOT NULL,
    creditor_ref       text        NOT NULL,
    amount_minor       bigint      NOT NULL CHECK (amount_minor > 0),
    currency           char(3)     NOT NULL,
    lifecycle          text        NOT NULL,
    digest             text        NOT NULL,
    manifest_signature text        NOT NULL,
    accepted_at        timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (stream, sequence)
);
CREATE TABLE stream_head (stream text PRIMARY KEY, last_sequence bigint NOT NULL);

-- Exactly one owner may write effects for a stream. Every takeover raises the epoch.
CREATE TABLE stream_ownership (
    stream      text PRIMARY KEY,
    epoch       bigint  NOT NULL DEFAULT 1,
    owner       text,
    lease_until timestamptz,
    halted      boolean NOT NULL DEFAULT false
);
CREATE TABLE epoch_history (
    stream     text        NOT NULL,
    epoch      bigint      NOT NULL,
    owner      text,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (stream, epoch)
);

CREATE TABLE active_policy (singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton), revision int NOT NULL);
CREATE TABLE policy_history (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    revision     int         NOT NULL,
    activated_by text        NOT NULL,
    activated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO active_policy(revision) VALUES (1);
INSERT INTO policy_history(revision, activated_by, activated_at) VALUES (1, 'migration', '-infinity');

-- Evidence, exactly as received (Avro binary). Reconciliation verifies it again from these bytes.
CREATE TABLE proposal_inbox (
    event_id        text PRIMARY KEY,
    stream          text        NOT NULL,
    message_key     text        NOT NULL,
    policy_revision int         NOT NULL,
    status          text        NOT NULL DEFAULT 'WAITING',
    reasons         text        NOT NULL DEFAULT '',
    payload         bytea       NOT NULL,
    traceparent     text,
    received_at     timestamptz NOT NULL DEFAULT clock_timestamp(),
    decided_at      timestamptz
);
CREATE INDEX proposal_key ON proposal_inbox (message_key, received_at);
CREATE TABLE review_inbox (
    event_id    text PRIMARY KEY,
    message_key text        NOT NULL,
    payload     bytea       NOT NULL,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX review_key ON review_inbox (message_key, received_at);
CREATE TABLE evidence_rejection (
    review_event_id   text        NOT NULL,
    proposal_event_id text        NOT NULL,
    reason            text        NOT NULL,
    rejected_at       timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (review_event_id, proposal_event_id)
);

CREATE TABLE effect_ledger (
    id                bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    stream            text        NOT NULL,
    sequence          bigint      NOT NULL,
    message_key       text        NOT NULL,
    proposal_event_id text        NOT NULL,
    debtor_ref        text        NOT NULL,
    creditor_ref      text        NOT NULL,
    amount_minor      bigint      NOT NULL,
    currency          text        NOT NULL,
    lifecycle         text        NOT NULL,
    digest            text        NOT NULL,
    epoch             bigint      NOT NULL,
    policy_revision   int         NOT NULL,
    writer            text        NOT NULL,
    committed_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    superseded_by     bigint
);
-- At most one live effect per source identity, whatever the application does.
CREATE UNIQUE INDEX effect_once ON effect_ledger (message_key) WHERE superseded_by IS NULL;
CREATE TABLE effect_evidence (
    effect_id       bigint NOT NULL REFERENCES effect_ledger (id),
    review_event_id text   NOT NULL REFERENCES review_inbox (event_id),
    PRIMARY KEY (effect_id, review_event_id)
);
CREATE TABLE stream_checkpoint (stream text PRIMARY KEY, sequence bigint NOT NULL);

CREATE TABLE recovery_exception (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    stream      text        NOT NULL,
    message_key text        NOT NULL,
    effect_id   bigint,
    kind        text        NOT NULL,
    detail      text        NOT NULL,
    status      text        NOT NULL DEFAULT 'OPEN',
    resolution  text,
    resolved_by text,
    note        text,
    opened_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    resolved_at timestamptz,
    UNIQUE NULLS NOT DISTINCT (message_key, effect_id, kind)
);
CREATE TABLE repair_request (
    message_key     text        NOT NULL,
    attempt         int         NOT NULL,
    epoch           bigint      NOT NULL,
    policy_revision int         NOT NULL,
    requested_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (message_key, attempt)
);
CREATE TABLE reassessment (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    message_key  text        NOT NULL,
    requested_by text        NOT NULL,
    reason       text        NOT NULL,
    requested_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE intake_outbox (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic       text        NOT NULL,
    message_key text        NOT NULL,
    contract    text        NOT NULL,
    payload     bytea       NOT NULL,
    traceparent text,
    created_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
    sent_at     timestamptz
);
CREATE INDEX intake_outbox_unsent ON intake_outbox (id) WHERE sent_at IS NULL;
CREATE TABLE gateway_outbox (LIKE intake_outbox INCLUDING ALL);
CREATE TABLE recovery_outbox (LIKE intake_outbox INCLUDING ALL);
