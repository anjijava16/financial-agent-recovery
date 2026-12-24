"""Deterministic trace model: 15 fault cases under all 16 combinations of the four controls.

Controls, in the paper's order: D source digest, F epoch fencing, A approval binding, R reconciliation.

Three records are processed. A failover happens after the second one; with R the new worker reconciles the
prefix before it continues, and halts if it finds a conflict. A rejected proposal is submitted again cleanly.
A denied one is not, unless reconciliation replays it (the fixture models a wrongly injected denial).
"""

import argparse
import csv
import itertools
from collections import Counter
from dataclasses import dataclass, field, replace
from pathlib import Path

from recovery_agents.integrity import source_digest

EPOCH, POLICY, ROLES = 2, 4, ("VALIDATION", "RISK")
RESULTS = Path(__file__).parent / "results"


def record(sequence: int) -> dict:
    row = {
        "stream": "s", "sequence": sequence, "messageKey": f"m{sequence}", "debtorRef": "A", "creditorRef": "B",
        "amountMinor": 100 * sequence, "currency": "USD", "lifecycle": "INSTRUCTED",
    }  # fmt: skip
    return row | {"digest": source_digest(row)}


SOURCE = {n: record(n) for n in (1, 2, 3)}


@dataclass(frozen=True)
class Review:
    role: str
    actor: str
    task: str
    proposal: str
    digest: str
    policy: int = POLICY
    allow: bool = True


@dataclass(frozen=True)
class Proposal:
    sequence: int
    payload: dict
    epoch: int = EPOCH
    # The faulty worker claims progress up to here when its commit succeeds.
    checkpoint: int = 0

    @property
    def task(self) -> str:
        return f"task-{self.sequence}"

    @property
    def id(self) -> str:
        return f"proposal-{self.sequence}"

    def reviews(self, **risk_changes) -> list[Review]:
        clean = [Review(r, r.lower(), self.task, self.id, SOURCE[self.sequence]["digest"]) for r in ROLES]
        return [clean[0], replace(clean[1], **risk_changes)]


def corrupt(sequence: int) -> dict:
    return SOURCE[sequence] | {"amountMinor": 999_999}


@dataclass(frozen=True)
class Case:
    name: str
    payload: str = "clean"
    epoch: int = EPOCH
    risk: dict = field(default_factory=dict)
    lose: bool = False
    skip_next: bool = False
    order: tuple = (1, 2, 3)
    repeat: bool = False
    preexisting: bool = False


CASES = [
    Case("clean"),
    Case("lost_acknowledgement", repeat=True),
    Case("duplicate_delivery", order=(1, 2, 2, 3, 3)),
    Case("checkpoint_gap", lose=True),
    Case("reordered_effects", order=(2, 1, 3)),
    Case("corrupt_payload", payload="corrupt"),
    Case("old_epoch", epoch=EPOCH - 1),
    Case("wrong_task", risk={"task": "task-3"}),
    Case("wrong_digest", risk={"digest": "0" * 64}),
    Case("old_policy", risk={"policy": POLICY - 1}),
    Case("wrong_actor", risk={"actor": "validation"}),
    Case("wrong_causation", risk={"proposal": "proposal-old"}),
    Case("denied_review", risk={"allow": False}),
    Case("corrupt_and_stale_review", "corrupt", EPOCH - 1, {"policy": POLICY - 1}, skip_next=True),
    Case("preexisting_conflict", preexisting=True),
]


class Run:
    def __init__(self, case: Case, digest: bool, fencing: bool, approval: bool, reconciliation: bool):
        self.case, self.d, self.f, self.a, self.r = case, digest, fencing, approval, reconciliation
        self.ledger: dict[int, tuple[Proposal, list[Review]]] = {}
        self.checkpoint = 0
        self.halted = False
        if case.preexisting:
            wrong = Proposal(2, corrupt(2))
            self.ledger[2] = (wrong, wrong.reviews())

    @staticmethod
    def bound(p: Proposal, q: Review) -> bool:
        own = (p.task, p.id, SOURCE[p.sequence]["digest"], POLICY)
        return (q.task, q.proposal, q.digest, q.policy) == own and q.actor == q.role.lower()

    def commit(self, p: Proposal, reviews: list[Review]) -> str:
        if self.d and source_digest(p.payload) != SOURCE[p.sequence]["digest"]:
            return "rejected"
        if self.f and p.epoch != EPOCH:
            return "rejected"
        if self.a and not all(self.bound(p, q) for q in reviews):
            return "rejected"
        if not all(q.allow for q in reviews):
            return "denied"
        self.ledger.setdefault(p.sequence, (p, reviews))  # unique identity key, in every variant
        self.checkpoint = max(self.checkpoint, p.sequence, p.checkpoint)
        return "committed"

    def clean(self, sequence: int) -> None:
        p = Proposal(sequence, SOURCE[sequence])
        self.commit(p, p.reviews())

    def deliver(self, sequence: int) -> None:
        if sequence != 2:
            self.clean(sequence)
            return
        c = self.case
        if c.lose:
            self.checkpoint = 2
            return
        payload = corrupt(2) if c.payload == "corrupt" else SOURCE[2]
        p = Proposal(2, payload, c.epoch, checkpoint=3 if c.skip_next else 0)
        for _ in range(2 if c.repeat else 1):
            if self.commit(p, p.reviews(**c.risk)) == "rejected":
                self.clean(2)

    def reconcile(self, through: int) -> None:
        for sequence in range(1, through + 1):
            if sequence in self.ledger:
                p, reviews = self.ledger[sequence]
                right = source_digest(p.payload) == SOURCE[sequence]["digest"] and p.epoch == EPOCH
                if not right or not all(self.bound(p, q) and q.allow for q in reviews):
                    self.halted = True
        if not self.halted:
            for sequence in range(1, through + 1):
                if sequence not in self.ledger:
                    self.clean(sequence)

    def execute(self) -> "Run":
        for position, sequence in enumerate(self.case.order):
            if sequence == 3 and self.case.order.index(3) == position:
                if self.r:
                    self.reconcile(2)  # failover
                if self.halted:
                    return self
                if self.checkpoint >= 3:
                    continue  # trusts the checkpoint
            self.deliver(sequence)
        if self.r:
            self.reconcile(3)
        return self


def audit(run: Run) -> dict:
    """Judges the final ledger against the source table, without looking at what the run decided."""
    found = Counter()
    found["missing"] = len(set(SOURCE) - set(run.ledger))
    for sequence, (p, reviews) in run.ledger.items():
        found["wrong"] += any(p.payload[k] != v for k, v in SOURCE[sequence].items())
        found["stale"] += p.epoch != EPOCH
        expected = {(role, role.lower()) for role in ROLES}
        matching = {
            (q.role, q.actor)
            for q in reviews
            if q.allow and q.task == f"task-{sequence}" and q.proposal == f"proposal-{sequence}"
            and q.digest == SOURCE[sequence]["digest"] and q.policy == POLICY
        }  # fmt: skip
        found["unbound"] += matching != expected
    violations = {k: found[k] for k in ("missing", "wrong", "stale", "unbound")}
    return {"complete": not run.halted and not any(violations.values()), "halted": run.halted, **violations}


def run_all() -> list[dict]:
    rows = []
    for bits in itertools.product((0, 1), repeat=4):
        for case in CASES:
            result = audit(Run(case, *map(bool, bits)).execute())
            rows.append({"controls": "".join(map(str, bits)), "case": case.name, **result})
    return rows


def summarise(rows: list[dict]) -> dict[str, dict]:
    columns = ("complete", "halted", "missing", "wrong", "stale", "unbound")
    summary: dict[str, dict] = {}
    for row in rows:
        target = summary.setdefault(row["controls"], dict.fromkeys(columns, 0))
        for column in columns:
            target[column] += bool(row[column])
    return summary


def write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, rows[0])
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", type=Path, default=RESULTS)
    out = parser.parse_args().out
    rows = run_all()
    write_csv(out / "reference_traces.csv", rows)
    summary = summarise(rows)
    write_csv(out / "reference_summary.csv", [{"controls": k, **v} for k, v in summary.items()])
    print("DFAR  complete halted missing wrong stale unbound")
    for controls, s in summary.items():
        print(controls, "".join(f"{v:8}" for v in s.values()))


if __name__ == "__main__":
    main()
