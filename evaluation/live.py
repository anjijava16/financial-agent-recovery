"""Fault injection against the running services.

This process takes the place of the agents: it answers the first attempt of each case with an injected fault and
every later attempt cleanly. Kafka, Schema Registry, PostgreSQL, the gateway and reconciliation are the real ones.
Stop the agent containers first, otherwise they answer too.
"""

import argparse
import json
import os
import subprocess
import time
import urllib.request
import uuid
from collections.abc import Callable
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from recovery_agents.contracts import AvroCodec, OutEvent
from recovery_agents.integrity import PAYLOAD_FIELDS, Signer, proposal_bytes, review_bytes

from .oracle import Oracle
from .reference_model import RESULTS, write_csv

ROOT = Path(__file__).parents[1]
# case -> (changes to the proposal, changes to the risk review, signer of the risk review)
FAULTS: dict[str, tuple[dict, dict, str]] = {
    "clean": ({}, {}, "RISK"),
    "duplicate_delivery": ({}, {}, "RISK"),
    "lost_proposal": ({}, {}, "RISK"),
    "reordered_effects": ({}, {}, "RISK"),
    "corrupt_payload": ({"amountMinor": 999_999}, {}, "RISK"),
    "old_epoch": ({"epoch": 0}, {}, "RISK"),
    "wrong_task": ({}, {"taskId": "another-task"}, "RISK"),
    "wrong_digest": ({}, {"digest": "0" * 64}, "RISK"),
    "old_policy": ({}, {"policyRevision": 0}, "RISK"),
    "wrong_actor": ({}, {"actor": "validation-agent"}, "VALIDATION"),
    "wrong_causation": ({}, {"proposalEventId": "another-proposal"}, "RISK"),
    "corrupt_and_stale_review": ({"amountMinor": 999_999, "epoch": 0}, {"policyRevision": 0}, "RISK"),
    "genuine_denial": ({}, {"decision": "DENY"}, "RISK"),
    "preexisting_conflict": ({}, {}, "RISK"),
}


class ScriptedAgents:
    def __init__(self, keys: dict[str, str], publish: Callable[[OutEvent], None]):
        self._signers = {role: Signer(keys[f"{role}_PRIVATE_KEY"]) for role in ("PLANNER", "VALIDATION", "RISK")}
        self._publish = publish

    def answer(self, accepted: dict, case: str) -> None:
        # Record 2 of each stream carries the fault, on its first attempt only.
        faulty = accepted["sequence"] == 2 and accepted["attempt"] == 1
        proposal_changes, review_changes, signed_by = FAULTS[case] if faulty else FAULTS["clean"]
        if faulty and case == "lost_proposal":
            return
        provenance = {"modelId": "none", "promptVersion": "fault-injection", "decisionMode": "SCRIPTED"}
        fields = ("taskId", "stream", "sequence", "messageKey", *PAYLOAD_FIELDS, "digest", "policyRevision", "epoch")
        proposal = {k: accepted[k] for k in fields} | {
            "eventId": str(uuid.uuid4()), "causationId": accepted["eventId"], "actor": "planner-agent",
            "rationale": "scripted", "occurredAt": 0, **provenance,
        }  # fmt: skip
        proposal |= proposal_changes
        proposal["signature"] = self._signers["PLANNER"].sign(proposal_bytes(proposal))
        events = [OutEvent("message.proposed", accepted["stream"], "message.proposed.v1", proposal)]
        for role in ("VALIDATION", "RISK"):
            review = {k: accepted[k] for k in ("taskId", "stream", "messageKey", "digest", "policyRevision")} | {
                "eventId": str(uuid.uuid4()), "proposalEventId": proposal["eventId"], "role": role,
                "actor": f"{role.lower()}-agent", "decision": "ALLOW", "summary": "scripted", "occurredAt": 0,
                **provenance,
            }  # fmt: skip
            signer = role
            if role == "RISK":
                review |= review_changes
                signer = signed_by
            review["signature"] = self._signers[signer].sign(review_bytes(review))
            events.append(OutEvent("message.reviewed", accepted["stream"], "message.reviewed.v1", review))
        if faulty and case == "reordered_effects":
            events.reverse()
        for event in events * (2 if faulty and case == "duplicate_delivery" else 1):
            self._publish(event)


def insert_conflict(dsn: str, stream: str, key: str) -> None:
    with psycopg.connect(dsn) as db:
        db.execute(
            "INSERT INTO effect_ledger(stream, sequence, message_key, proposal_event_id, debtor_ref, creditor_ref,"
            " amount_minor, currency, lifecycle, digest, epoch, policy_revision, writer)"
            " SELECT stream, sequence, message_key, 'preexisting', debtor_ref, creditor_ref, 1, currency, lifecycle,"
            " digest, 1, 1, 'injected' FROM source_journal WHERE stream = %s AND message_key = %s",
            [stream, key],
        )


def run(
    submit: Callable[[str, str], None],
    consumer: Consumer,
    decode: Callable[[str, bytes], dict],
    agents: ScriptedAgents,
    oracle: Oracle,
    dsn: str,
    controls: str,
    timeout: float,
    disturb: Callable[[], None] | None = None,
) -> list[dict]:
    run_id = uuid.uuid4().hex[:8]
    streams = {f"{run_id}-{case.replace('_', '-')}": case for case in FAULTS}
    consumer.subscribe(["message.accepted"])
    for stream, case in streams.items():
        for n in (1, 2, 3):
            submit(stream, f"{stream}-{n}")
        if case == "preexisting_conflict":
            insert_conflict(dsn, stream, f"{stream}-2")
    started = time.monotonic()
    disturb_at = started + 5 if disturb else None
    finished: dict[str, tuple[float, dict]] = {}
    last_audit = 0.0
    while time.monotonic() - started < timeout and len(finished) < len(streams):
        message = consumer.poll(0.2)
        if message is not None and message.error() is None:
            event = decode("message.accepted", message.value())
            if event["stream"] in streams:
                agents.answer(event, streams[event["stream"]])
        if disturb_at and time.monotonic() > disturb_at:
            disturb()
            disturb_at = None
        if time.monotonic() - last_audit > 1:
            last_audit = time.monotonic()
            for stream in streams.keys() - finished.keys():
                result = oracle.audit(stream)
                # A genuine denial is a final answer too: it must stay unresolved, not be forced through.
                denied = result["denied"] and result["denied"] == result["missing"]
                if (result["complete"] or result["halted"] or denied) and disturb_at is None:
                    finished[stream] = (time.monotonic() - started, result)
    rows = []
    for stream, case in streams.items():
        seconds, result = finished.get(stream, (None, oracle.audit(stream)))
        rows.append({"controls": controls, "case": case, "seconds": round(seconds, 1) if seconds else "", **result})
    return rows


def read_env(path: Path) -> dict[str, str]:
    lines = [line for line in path.read_text().splitlines() if "=" in line and not line.startswith("#")]
    return dict(line.split("=", 1) for line in lines)


def http_submit(base: str, api_key: str) -> Callable[[str, str], None]:
    def submit(stream: str, key: str) -> None:
        body = {
            "stream": stream, "messageKey": key, "debtorRef": "ACCT-1", "creditorRef": "ACCT-2", "amountMinor": 12_345,
            "currency": "USD",
        }  # fmt: skip
        headers = {"X-API-Key": api_key, "Content-Type": "application/json"}
        request = urllib.request.Request(f"{base}/api/messages", json.dumps(body).encode(), headers)
        with urllib.request.urlopen(request, timeout=30):
            pass

    return submit


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--controls", required=True, help="label of the running configuration, for example 1111")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--registry", default="http://localhost:8081")
    parser.add_argument("--intake", default="http://localhost:8088")
    parser.add_argument("--dsn", default=os.environ.get("LEDGER_DSN"), help="superuser DSN (or LEDGER_DSN)")
    parser.add_argument("--timeout", type=float, default=180)
    parser.add_argument("--disturb", help="command to run after 5 s, e.g. 'docker compose restart commit-gateway'")
    args = parser.parse_args()
    if not args.dsn:
        parser.error("--dsn or LEDGER_DSN is required")
    codec = AvroCodec(SchemaRegistryClient({"url": args.registry}), ROOT / "contracts")
    producer = Producer({"bootstrap.servers": args.bootstrap, "enable.idempotence": True})
    consumer = Consumer(
        {"bootstrap.servers": args.bootstrap, "group.id": f"fault-injection-{uuid.uuid4()}",
         "auto.offset.reset": "earliest", "isolation.level": "read_committed"}
    )  # fmt: skip

    def publish(event: OutEvent) -> None:
        producer.produce(event.topic, key=event.key, value=codec.encode(event))
        if producer.flush(30):
            raise RuntimeError("event was not acknowledged")

    disturb = (lambda: subprocess.run(args.disturb.split(), check=True, cwd=ROOT)) if args.disturb else None
    rows = run(
        http_submit(args.intake, os.environ["API_KEY"]), consumer, codec.decode,
        ScriptedAgents(read_env(ROOT / "secrets/keys.env"), publish), Oracle(args.dsn, ROOT / "secrets/actors.yml"),
        args.dsn, args.controls, args.timeout, disturb,
    )  # fmt: skip
    consumer.close()
    write_csv(RESULTS / f"live_{args.controls}.csv", rows)
    for row in rows:
        print(row)


if __name__ == "__main__":
    main()
