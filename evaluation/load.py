"""Clean workload against the full stack, agents included. Reports throughput and commit latency."""

import argparse
import math
import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from .live import ROOT, http_submit
from .oracle import Oracle


def percentile(values: list[float], p: float) -> float:
    """Nearest rank; values must be sorted."""
    return values[max(0, math.ceil(len(values) * p / 100) - 1)]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--messages", type=int, default=500)
    parser.add_argument("--streams", type=int, default=2)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--intake", default="http://localhost:8088")
    parser.add_argument("--dsn", default=os.environ.get("LEDGER_DSN"))
    parser.add_argument("--timeout", type=float, default=600)
    args = parser.parse_args()
    run, submit = f"load-{uuid.uuid4().hex[:8]}", http_submit(args.intake, os.environ["API_KEY"])
    oracle = Oracle(args.dsn, Path(ROOT / "secrets/actors.yml"))
    started = time.monotonic()
    with ThreadPoolExecutor(args.concurrency) as pool:
        list(pool.map(lambda n: submit(f"{run}-{n % args.streams}", f"{run}-m{n}"), range(args.messages)))
    submitted = time.monotonic() - started
    while len(oracle.latencies(run)) < args.messages and time.monotonic() - started < args.timeout:
        time.sleep(1)
    elapsed, values = time.monotonic() - started, oracle.latencies(run)
    print(f"committed {len(values)}/{args.messages} in {elapsed:.1f}s (submission took {submitted:.1f}s)")
    if values:
        print(" ".join(f"p{p}={percentile(values, p):.3f}s" for p in (50, 95, 99)))
    for n in range(args.streams):
        print(f"{run}-{n}", oracle.audit(f"{run}-{n}"))


if __name__ == "__main__":
    main()
