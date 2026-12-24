"""What every live agent run needs: models, tools, budgets and an event loop."""

import asyncio
import threading
import time
from collections.abc import AsyncIterator, Coroutine
from contextlib import asynccontextmanager

import yaml
from fastmcp import Client
from langchain.agents.middleware import ModelCallLimitMiddleware, ToolCallLimitMiddleware
from langchain.mcp import MCPAdapter
from langchain_core.callbacks import UsageMetadataCallbackHandler
from langchain_core.language_models import BaseChatModel
from langchain_core.tools import BaseTool
from prometheus_client import Counter, Histogram

from .governance import Limits, Policy
from .models import build_model, model_id
from .settings import Settings

TOKENS = Counter("agent_tokens_total", "Model tokens", ["agent", "model", "kind"])
RUNS = Histogram("agent_run_seconds", "Live agent run", ["agent"], buckets=(1, 2, 5, 10, 20, 40, 80, 160, 300))


class AsyncRunner:
    """One event loop in one thread. Model and MCP clients keep connections that belong to a loop."""

    def __init__(self):
        self._loop = asyncio.new_event_loop()
        threading.Thread(target=self._loop.run_forever, name="agent-loop", daemon=True).start()

    def run(self, work: Coroutine, seconds: float):
        async def bounded():
            return await asyncio.wait_for(work, seconds)

        # The caller's context, and with it the trace, is carried over to the loop.
        return asyncio.run_coroutine_threadsafe(bounded(), self._loop).result()

    def close(self) -> None:
        self._loop.call_soon_threadsafe(self._loop.stop)


class AgentRuntime:
    def __init__(self, s: Settings, policy: Policy):
        config = yaml.safe_load((s.config_dir / "models.yaml").read_text())
        self._s, self._policy, self._runner = s, policy, AsyncRunner()
        self._providers: dict[str, str] = config["profiles"]
        self._seats: dict[str, str] = config["seats"][s.agent_role]
        self.limits: Limits = policy.limits(s.agent_role)
        for profile in self._seats.values():
            policy.require(s.agent_role, "model.use", profile)

    @property
    def main_model_id(self) -> str:
        return model_id(self._providers[self._seats["main"]], self._s)

    def describe(self) -> dict:
        return {seat: model_id(self._providers[p], self._s) for seat, p in self._seats.items()}

    def model(self, seat: str = "main") -> BaseChatModel:
        profile = self._seats[seat]
        return build_model(self._providers[profile], profile, self._s)

    def budget(self) -> list:
        """Hard stops for a run that keeps calling tools or models."""
        return [
            ModelCallLimitMiddleware(run_limit=self.limits.model_calls, exit_behavior="error"),
            ToolCallLimitMiddleware(run_limit=self.limits.tool_calls, exit_behavior="error"),
        ]

    @asynccontextmanager
    async def tools(self) -> AsyncIterator[list[BaseTool]]:
        """Tools the MCP server grants to this agent. The server decides again on every call."""
        client = Client(self._s.mcp_url, auth=self._s.mcp_token.get_secret_value(), timeout=30)
        async with MCPAdapter(client) as adapter:
            yield await adapter.list_tools()

    def run(self, work, *args):
        """Runs ``await work(*args, config)`` within the time limit and counts its tokens."""
        usage, started = UsageMetadataCallbackHandler(), time.perf_counter()
        try:
            return self._runner.run(work(*args, {"callbacks": [usage]}), self.limits.seconds)
        finally:
            RUNS.labels(self._s.agent_role).observe(time.perf_counter() - started)
            for model, count in usage.usage_metadata.items():
                TOKENS.labels(self._s.agent_role, model, "input").inc(count["input_tokens"])
                TOKENS.labels(self._s.agent_role, model, "output").inc(count["output_tokens"])

    def close(self) -> None:
        self._runner.close()
