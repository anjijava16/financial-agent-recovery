"""Evaluate one reviewer on labelled messages, without Kafka.

    AGENT_ROLE=risk python -m recovery_agents.evaluate --repeats 5 --max-false-approvals 0

Runs the agent exactly as the worker does: same models, tools, skills, budgets and validation.
"""

import argparse
import csv
import json
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path

from .contracts import PROPOSED
from .governance import Policy
from .handlers import build_handlers
from .integrity import source_digest
from .runtime import AgentRuntime
from .settings import PROJECT, Settings


def load_cases(file: Path, role: str) -> list[dict]:
    return [c for c in map(json.loads, file.read_text().splitlines()) if role in c["expected"]]


def run(s: Settings, cases: list[dict], repeats: int) -> list[dict]:
    runtime = AgentRuntime(s, Policy(s.governance_file, s.opa_url))
    review = build_handlers(s, runtime)[PROPOSED]
    rows = []
    for case in cases:
        for repeat in range(repeats):
            event = {
                "eventId": f"{case['id']}-{repeat}", "taskId": case["id"], "stream": "eval", "sequence": 1,
                "messageKey": case["id"], "lifecycle": "INSTRUCTED", "policyRevision": 1, **case["message"],
            }  # fmt: skip
            event["digest"] = source_digest(event)
            started = time.perf_counter()
            try:
                result = review(case["id"], event)[0].value
                decision, summary = result["decision"], result["summary"]
            except Exception as e:  # noqa: BLE001 - a crash is a result here
                decision, summary = "error", f"{type(e).__name__}: {e}"[:300]
            rows.append(
                {
                    "case": case["id"],
                    "repeat": repeat,
                    "expected": "|".join(case["expected"][s.agent_role]),
                    "decision": decision,
                    "correct": decision in case["expected"][s.agent_role],
                    "seconds": round(time.perf_counter() - started, 2),
                    "summary": summary,
                }  # fmt: skip
            )
    runtime.close()
    return rows


def summarise(rows: list[dict]) -> dict:
    by_case = defaultdict(list)
    for row in rows:
        by_case[row["case"]].append(row["decision"])
    # Agreement: how often a repeat gives that case's most common answer. 1.0 means fully stable.
    stable = sum(Counter(d).most_common(1)[0][1] for d in by_case.values())
    return {
        "runs": len(rows),
        "accuracy": round(sum(r["correct"] for r in rows) / len(rows), 3),
        # The costly mistake: approving something the label says must not be approved.
        "false_approvals": sum(r["decision"] == "ALLOW" and not r["correct"] for r in rows),
        "uncertain": sum(r["decision"] == "UNCERTAIN" for r in rows),
        "errors": sum(r["decision"] == "error" for r in rows),
        "agreement": round(stable / len(rows), 3),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Evaluate one reviewer on labelled messages.")
    parser.add_argument("--cases", type=Path, default=PROJECT / "evals/messages.jsonl")
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--min-accuracy", type=float, default=0.0)
    parser.add_argument("--max-false-approvals", type=int)
    args = parser.parse_args()
    s = Settings()
    if s.agent_role not in ("validation", "risk"):
        parser.error("set AGENT_ROLE to validation or risk")
    rows = run(s, load_cases(args.cases, s.agent_role), args.repeats)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        with args.out.open("w", newline="") as f:
            writer = csv.DictWriter(f, rows[0])
            writer.writeheader()
            writer.writerows(rows)
    summary = summarise(rows)
    print(json.dumps({"role": s.agent_role, "mode": s.decision_mode, **summary}, indent=2))
    allowed = args.max_false_approvals
    if summary["accuracy"] < args.min_accuracy or (allowed is not None and summary["false_approvals"] > allowed):
        sys.exit(1)


if __name__ == "__main__":
    main()
