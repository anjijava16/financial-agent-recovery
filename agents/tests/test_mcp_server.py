import asyncio

import httpx
import pytest
from conftest import GOVERNANCE, TOKENS
from fastmcp import Client
from fastmcp.exceptions import ToolError

from recovery_agents.governance import Policy, PolicyDenied, PolicyUnavailable
from recovery_agents.mcp_server.server import McpSettings, create_server


def call(url: str, token: str | None, work):
    async def run():
        async with Client(url, auth=token) as client:
            return await work(client)

    return asyncio.run(run())


def names(url, role):
    return {t.name for t in call(url, TOKENS[role], lambda c: c.list_tools())}


def test_each_agent_sees_only_its_tools(mcp_url):
    assert names(mcp_url, "validation") == names(mcp_url, "planner") == {"get_policy"}
    assert names(mcp_url, "risk") == {"get_policy", "lookup_counterparty"}
    assert "get_exception_evidence" in names(mcp_url, "exception")


def test_hidden_tools_cannot_be_called_either(mcp_url):
    with pytest.raises(ToolError, match="risk may not tool.call get_exception_evidence"):
        call(mcp_url, TOKENS["risk"], lambda c: c.call_tool("get_exception_evidence", {"exception_id": 1}))


@pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer wrong-token-0123456789"}])
def test_unauthenticated_callers_are_rejected(mcp_url, headers):
    body = {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}
    accept = {"Accept": "application/json, text/event-stream"}
    assert httpx.post(mcp_url, json=body, headers=headers | accept).status_code == 401


def test_tool_input_is_validated(mcp_url):
    for bad in ("../../etc/passwd", 0, 99):
        with pytest.raises(ToolError):
            call(mcp_url, TOKENS["risk"], lambda c, bad=bad: c.call_tool("get_policy", {"revision": bad}))


def test_server_refuses_to_start_without_authentication():
    with pytest.raises(ValueError, match="never runs without authentication"):
        create_server(McpSettings(_env_file=None))


def test_policy_engine_and_local_rules_agree(opa_url):
    remote, local = Policy(GOVERNANCE / "data.json", opa_url), Policy(GOVERNANCE / "data.json", None)
    for agent in ("planner", "validation", "risk", "exception", "ghost"):
        for action, resource in (
            ("tool.call", "get_exception_evidence"), ("event.publish", "message.reviewed"),
            ("event.publish", "message.outcome"),
            ("model.use", "intake"), ("delete", "x"),
        ):  # fmt: skip
            assert remote.allows(agent, action, resource)[0] == local.allows(agent, action, resource)[0]
    with pytest.raises(PolicyDenied):
        remote.require("planner", "event.publish", "message.reviewed")


def test_nothing_is_allowed_when_the_policy_engine_is_down():
    with pytest.raises(PolicyUnavailable):
        Policy(GOVERNANCE / "data.json", "http://127.0.0.1:9").require("planner", "event.publish", "message.proposed")
