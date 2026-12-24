"""Who is calling, and what may they do. Both questions are answered on the server for every request."""

import hashlib
import hmac
import logging
from collections.abc import Sequence

from fastmcp.exceptions import ToolError
from fastmcp.server.auth import AccessToken, TokenVerifier
from fastmcp.server.dependencies import get_access_token
from fastmcp.server.middleware import Middleware, MiddlewareContext
from prometheus_client import Counter

from ..governance import Policy, PolicyDenied, PolicyUnavailable

audit = logging.getLogger("mcp.audit")
CALLS = Counter("mcp_tool_calls_total", "Tool calls by result", ["agent", "tool", "result"])


class AgentTokens(TokenVerifier):
    """Static bearer tokens, one per agent, kept only as digests.

    For a shared environment set MCP_JWKS_URI instead, and let the identity provider issue short-lived tokens.
    """

    def __init__(self, tokens: dict[str, str]):
        super().__init__()
        if any(len(token) < 16 for token in tokens.values()):
            raise ValueError("MCP tokens need at least 16 characters")
        self._digests = {agent: hashlib.sha256(token.encode()).digest() for agent, token in tokens.items()}

    async def verify_token(self, token: str) -> AccessToken | None:
        supplied, match = hashlib.sha256(token.encode()).digest(), None
        for agent, digest in self._digests.items():
            if hmac.compare_digest(digest, supplied):
                match = agent
        return AccessToken(token=token, client_id=match, scopes=[]) if match else None


def caller() -> str:
    token = get_access_token()
    if token is None:
        raise ToolError("not authenticated")
    return token.client_id


class ToolAuthorization(Middleware):
    """Hides tools an agent may not use, and refuses them again when they are called."""

    def __init__(self, policy: Policy):
        self._policy = policy

    async def on_list_tools(self, context: MiddlewareContext, call_next) -> Sequence:
        agent = caller()
        return [t for t in await call_next(context) if self._policy.allows(agent, "tool.call", t.name)[0]]

    async def on_call_tool(self, context: MiddlewareContext, call_next):
        agent, tool, result = caller(), context.message.name, "error"
        try:
            self._policy.require(agent, "tool.call", tool)
            response = await call_next(context)
            result = "ok"
            return response
        except (PolicyDenied, PolicyUnavailable) as e:
            result = "denied"
            raise ToolError(str(e)) from e
        finally:
            CALLS.labels(agent, tool, result).inc()
            # Argument names only: values may hold data that does not belong in a log.
            audit.info(
                "agent=%s tool=%s arguments=%s result=%s", agent, tool, sorted(context.message.arguments or {}), result
            )
