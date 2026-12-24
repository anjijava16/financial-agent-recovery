"""Deterministic checks that run before any model. A model can be stricter than these rules, never looser."""

import json
from pathlib import Path

from .integrity import source_digest


class Policies:
    def __init__(self, contracts_dir: Path):
        self._dir = contracts_dir / "policies"

    def get(self, revision: int) -> dict | None:
        path = self._dir / f"{int(revision)}.json"
        return json.loads(path.read_text()) if path.exists() else None


def validation_failure(proposal: dict, policy: dict) -> str | None:
    if source_digest(proposal) != proposal["digest"]:
        return "content does not match the source descriptor"
    if proposal["amountMinor"] <= 0:
        return "amount must be positive"
    if proposal["currency"] not in policy["allowedCurrencies"]:
        return f"currency {proposal['currency']} is not allowed"
    if proposal["lifecycle"] not in policy["allowedLifecycles"]:
        return f"lifecycle {proposal['lifecycle']} is not allowed"
    if proposal["debtorRef"] == proposal["creditorRef"]:
        return "debtor and creditor are the same"
    return None


def risk_failure(proposal: dict, policy: dict) -> str | None:
    if proposal["amountMinor"] > policy["maxAmountMinor"]:
        return f"amount exceeds the limit of policy {policy['revision']}"
    blocked = {proposal["debtorRef"], proposal["creditorRef"]} & set(policy["blockedCounterparties"])
    return f"blocked counterparty: {', '.join(sorted(blocked))}" if blocked else None


FAILURE = {"validation": validation_failure, "risk": risk_failure}
