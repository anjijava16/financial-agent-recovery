"""Read-only view of the ledger for the exception analyst, through a database role that can only read."""

import io
import json
from pathlib import Path

import fastavro
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

_CONTENT = "debtor_ref, creditor_ref, amount_minor, currency, lifecycle, digest"


class Evidence:
    def __init__(self, dsn: str, contracts_dir: Path):
        options = {"options": "-c default_transaction_read_only=on", "row_factory": dict_row}
        self._pool = ConnectionPool(dsn, min_size=0, max_size=4, kwargs=options)
        self._review = json.loads((contracts_dir / "avro/message.reviewed.v1.avsc").read_text())

    def for_exception(self, exception_id: int) -> dict | None:
        with self._pool.connection() as db:

            def one(sql: str, *values) -> dict | None:
                return db.execute(sql, values).fetchone()

            exception = one(
                "SELECT id, stream, message_key, effect_id, kind, detail, status FROM recovery_exception WHERE id = %s",
                exception_id,
            )
            if exception is None:
                return None
            key, effect_id = exception["message_key"], exception["effect_id"]
            source = one(f"SELECT sequence, {_CONTENT} FROM source_journal WHERE message_key = %s", key)
            effect = one(
                f"SELECT sequence, {_CONTENT}, epoch, policy_revision, writer, committed_at::text AS committed_at,"
                " proposal_event_id FROM effect_ledger WHERE id = %s",
                effect_id,
            )
            rows = db.execute(
                "SELECT r.payload, e.effect_id IS NOT NULL AS used, x.reason FROM review_inbox r"
                " LEFT JOIN effect_evidence e ON e.review_event_id = r.event_id AND e.effect_id = %s"
                " LEFT JOIN evidence_rejection x ON x.review_event_id = r.event_id"
                " WHERE r.message_key = %s ORDER BY r.received_at LIMIT 20",
                [effect_id, key],
            ).fetchall()
            attempts = one("SELECT count(*) AS n FROM repair_request WHERE message_key = %s", key)["n"]
        differs = [k for k in _CONTENT.split(", ") if source and effect and source[k] != effect[k]]
        reviews = []
        for row in rows:
            q = fastavro.schemaless_reader(io.BytesIO(row["payload"]), self._review)
            reviews.append(
                {k: q[k] for k in ("role", "decision", "summary", "proposalEventId", "policyRevision")}
                | {"usedByEffect": row["used"], "rejectedBecause": row["reason"]}
            )
        return {
            "exception": exception,
            "source": source,
            "effect": effect,
            "differingFields": differs,
            "reviews": reviews,
            "repairAttempts": attempts,
        }
