"""Asks the policy engine before an agent uses a tool, a model or a topic. Everything fails closed."""

import json
from dataclasses import dataclass
from pathlib import Path

import httpx
from prometheus_client import Counter

DENIED = Counter("agent_policy_denials_total", "Actions refused by policy", ["agent", "action", "resource"])


class PolicyDenied(PermissionError):
    """The policy says no. Retrying will not help."""


class PolicyUnavailable(RuntimeError):
    """The policy engine did not answer. Nothing is allowed until it does."""


@dataclass(frozen=True)
class Limits:
    model_calls: int
    tool_calls: int
    seconds: int


class Policy:
    """Uses OPA when a URL is set. Without one, applies the same data file in process (tests and local runs)."""

    def __init__(self, data_file: Path, opa_url: str | None):
        self._data = json.loads(data_file.read_text())["grants"]
        self._url = f"{opa_url.rstrip('/')}/v1/data/authz/decision" if opa_url else None
        self._http = httpx.Client(timeout=5)

    def limits(self, agent: str) -> Limits:
        return Limits(**self._data[agent]["limits"])

    def allows(self, agent: str, action: str, resource: str) -> tuple[bool, str]:
        if self._url is None:
            granted = resource in self._data.get(agent, {}).get("allow", {}).get(action, [])
            return granted, "granted" if granted else f"{agent} may not {action} {resource}"
        try:
            question = {"input": {"agent": agent, "action": action, "resource": resource}}
            response = self._http.post(self._url, json=question)
            response.raise_for_status()
            result = response.json()["result"]
            return result["allow"] is True, result["reason"]
        except (httpx.HTTPError, KeyError, ValueError, TypeError) as e:
            raise PolicyUnavailable(f"policy engine gave no decision: {type(e).__name__}") from e

    def require(self, agent: str, action: str, resource: str) -> None:
        allowed, reason = self.allows(agent, action, resource)
        if not allowed:
            DENIED.labels(agent, action, resource).inc()
            raise PolicyDenied(reason)
