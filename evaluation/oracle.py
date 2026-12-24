"""Independent audit of a real run.

Reads the database as a superuser and shares no code with the Java services: it has its own hashing,
signature verification and SQL. It never calls the reconciliation API, so a bug there cannot hide itself.
"""

import base64
import hashlib
import io
import json
import struct
from collections import Counter
from pathlib import Path

import fastavro
import psycopg
import yaml
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

AVRO = Path(__file__).parents[1] / "contracts/avro"
ROLES = {"VALIDATION", "RISK"}


def _bytes(*fields) -> bytes:
    out = b""
    for f in fields:
        raw = str(f).encode("utf-8")
        out += struct.pack(">I", len(raw)) + raw
    return out


def _decode(contract: str, payload: bytes) -> dict:
    return fastavro.schemaless_reader(io.BytesIO(payload), json.loads((AVRO / f"{contract}.avsc").read_text()))


class Oracle:
    def __init__(self, dsn: str, actors_file: Path):
        self._dsn = dsn
        self._actors = {
            name: value.split(":", 1)
            for name, value in yaml.safe_load(actors_file.read_text())["app"]["actors"].items()
        }

    def _signed(self, actor: str, role: str, message: bytes, signature: str) -> bool:
        if self._actors.get(actor, [None])[0] != role:
            return False
        try:
            key = Ed25519PublicKey.from_public_bytes(base64.b64decode(self._actors[actor][1]))
            key.verify(base64.b64decode(signature), message)
            return True
        except (InvalidSignature, ValueError):
            return False

    def _authorised(self, db, effect_id: int, proposal_id: str, digest: str, policy: int) -> bool:
        row = db.execute("SELECT payload FROM proposal_inbox WHERE event_id = %s", [proposal_id]).fetchone()
        if row is None:
            return False
        p = _decode("message.proposed.v1", row[0])
        proposal = _bytes("proposal.v1", p["eventId"], p["taskId"], p["stream"], p["sequence"], p["messageKey"],
                          p["digest"], p["policyRevision"], p["epoch"], p["actor"])  # fmt: skip
        if not self._signed(p["actor"], "PLANNER", proposal, p["signature"]):
            return False
        roles = set()
        for (payload,) in db.execute(
            "SELECT r.payload FROM effect_evidence e JOIN review_inbox r ON r.event_id = e.review_event_id"
            " WHERE e.effect_id = %s", [effect_id],
        ):  # fmt: skip
            q = _decode("message.reviewed.v1", payload)
            message = _bytes("review.v1", q["eventId"], q["taskId"], q["proposalEventId"], q["messageKey"], q["digest"],
                             q["policyRevision"], q["role"], q["actor"], q["decision"], q["modelId"],
                             q["decisionMode"])  # fmt: skip
            bound = (q["taskId"], q["proposalEventId"], q["digest"], q["policyRevision"], q["decision"])
            if bound == (p["taskId"], p["eventId"], digest, policy, "ALLOW") and self._signed(
                q["actor"], q["role"], message, q["signature"]
            ):
                roles.add(q["role"])
        return roles >= ROLES

    def audit(self, stream: str) -> dict:
        found: Counter = Counter()
        with psycopg.connect(self._dsn) as db:
            source = {
                row[0]: row[1:]
                for row in db.execute(
                    "SELECT message_key, sequence, debtor_ref, creditor_ref, amount_minor, currency, lifecycle"
                    " FROM source_journal WHERE stream = %s",
                    [stream],
                )  # fmt: skip
            }
            effects = db.execute(
                "SELECT e.id, e.message_key, e.sequence, e.debtor_ref, e.creditor_ref, e.amount_minor, e.currency,"
                " e.lifecycle, e.epoch, e.policy_revision, e.proposal_event_id,"
                " (SELECT max(h.epoch) FROM epoch_history h WHERE h.stream = e.stream"
                "   AND h.started_at <= e.committed_at),"
                " (SELECT p.revision FROM policy_history p WHERE p.activated_at <= e.committed_at"
                "   ORDER BY p.id DESC LIMIT 1)"
                " FROM effect_ledger e WHERE e.stream = %s AND e.superseded_by IS NULL", [stream],
            ).fetchall()  # fmt: skip
            halted = db.execute("SELECT halted FROM stream_ownership WHERE stream = %s", [stream]).fetchone()
            attempts = db.execute(
                "SELECT count(*) FROM repair_request r JOIN source_journal s USING (message_key) WHERE s.stream = %s",
                [stream],
            ).fetchone()[0]
            seen = Counter(e[1] for e in effects)
            found["missing"] = len(source.keys() - seen.keys())
            found["denied"] = db.execute(
                "SELECT count(*) FROM (SELECT DISTINCT ON (p.message_key) p.message_key, p.status FROM proposal_inbox p"
                " JOIN source_journal s USING (message_key) WHERE s.stream = %s AND p.status <> 'WAITING'"
                " ORDER BY p.message_key, p.decided_at DESC) d WHERE d.status = 'DENIED'"
                " AND NOT EXISTS (SELECT 1 FROM effect_ledger e WHERE e.message_key = d.message_key"
                "   AND e.superseded_by IS NULL)", [stream],
            ).fetchone()[0]  # fmt: skip
            found["extra"] = len(seen.keys() - source.keys())
            found["duplicate"] = sum(n - 1 for n in seen.values())
            for e in effects:
                accepted = source.get(e[1])
                if accepted is None:
                    continue
                digest = hashlib.sha256(_bytes("source.v1", stream, accepted[0], e[1], *accepted[1:])).hexdigest()
                found["wrong"] += tuple(e[2:8]) != tuple(accepted)
                found["stale"] += e[8] != e[11]
                found["unbound"] += not self._authorised(db, e[0], e[10], digest, e[12])
        columns = ("missing", "extra", "duplicate", "wrong", "stale", "unbound")
        violations = {c: found[c] for c in columns}
        is_halted = bool(halted and halted[0])
        complete = bool(source) and not is_halted and not any(violations.values())
        return {
            "accepted": len(source),
            "complete": complete,
            "halted": is_halted,
            **violations,
            "denied": found["denied"],
            "repairs": attempts,
        }

    def latencies(self, prefix: str) -> list[float]:
        """Seconds from journal acceptance to effect commit, both measured by the database clock."""
        with psycopg.connect(self._dsn) as db:
            return [
                float(row[0])
                for row in db.execute(
                    "SELECT extract(epoch FROM e.committed_at - s.accepted_at) FROM effect_ledger e"
                    " JOIN source_journal s USING (message_key) WHERE starts_with(s.stream, %s)"
                    " AND e.superseded_by IS NULL ORDER BY 1",
                    [prefix],
                )  # fmt: skip
            ]
