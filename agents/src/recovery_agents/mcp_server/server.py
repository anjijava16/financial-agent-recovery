"""FastMCP server over streamable HTTP. Every tool is read-only."""

import json
import logging
from pathlib import Path
from typing import Annotated, Literal

from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.auth.providers.jwt import JWTVerifier
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from ..governance import Policy
from .auth import AgentTokens, ToolAuthorization
from .evidence import Evidence

PROJECT = Path(__file__).parents[3]


class McpSettings(BaseSettings):
    model_config = SettingsConfigDict(extra="ignore")

    # One token per agent as JSON, for example {"planner": "...", "risk": "..."}
    mcp_tokens: dict[str, SecretStr] = {}
    # Alternative for shared environments: verify JWTs whose client_id or subject is the agent name.
    mcp_jwks_uri: str | None = None
    mcp_jwt_issuer: str | None = None
    mcp_jwt_audience: str | None = None
    opa_url: str | None = None
    governance_file: Path = PROJECT.parent / "governance" / "data.json"
    knowledge_dir: Path = PROJECT / "knowledge"
    contracts_dir: Path = PROJECT.parent / "contracts"
    evidence_db_url: SecretStr | None = None
    mcp_port: int = 8000


def create_server(s: McpSettings) -> FastMCP:
    if s.mcp_jwks_uri:
        if not (s.mcp_jwt_issuer and s.mcp_jwt_audience):
            raise ValueError("MCP_JWT_ISSUER and MCP_JWT_AUDIENCE are required with MCP_JWKS_URI")
        auth = JWTVerifier(jwks_uri=s.mcp_jwks_uri, issuer=s.mcp_jwt_issuer, audience=s.mcp_jwt_audience)
    elif s.mcp_tokens:
        auth = AgentTokens({agent: token.get_secret_value() for agent, token in s.mcp_tokens.items()})
    else:
        raise ValueError("set MCP_TOKENS or MCP_JWKS_URI: this server never runs without authentication")
    parties = {p["reference"]: p for p in json.loads((s.knowledge_dir / "counterparties.json").read_text())}
    recovery = json.loads((s.knowledge_dir / "recovery.json").read_text())
    evidence = Evidence(s.evidence_db_url.get_secret_value(), s.contracts_dir) if s.evidence_db_url else None
    server = FastMCP(
        "recovery-agent-tools",
        instructions="Read-only tools for reviewing messages and explaining exceptions.",
        auth=auth,
        middleware=[ToolAuthorization(Policy(s.governance_file, s.opa_url))],
        mask_error_details=True,
    )

    @server.tool
    def get_policy(revision: Annotated[int, Field(ge=1, le=10_000)]) -> dict:
        """Read one revision of the message policy: limits, currencies and block list."""
        file = s.contracts_dir / "policies" / f"{revision}.json"
        if not file.exists():
            raise ToolError(f"no policy revision {revision}")
        return json.loads(file.read_text())

    @server.tool
    def lookup_counterparty(reference: Annotated[str, Field(min_length=1, max_length=80)]) -> dict:
        """Status, risk tier and notes of one account reference. Unknown references are reported as such."""
        return parties.get(reference, {"reference": reference, "status": "unknown", "riskTier": "unknown"})

    @server.tool
    def describe_exception(kind: Annotated[str, Field(pattern=r"^[A-Z_]{3,40}$")]) -> str:
        """What an integrity exception kind means."""
        return recovery["exceptions"].get(kind, "Unknown kind. Escalate.")

    @server.tool
    def describe_resolution(resolution: Literal["ACCEPT_AS_IS", "COMPENSATE", "ESCALATE"]) -> str:
        """What a resolution changes in the ledger."""
        return recovery["resolutions"][resolution]

    @server.tool
    def get_exception_evidence(exception_id: Annotated[int, Field(ge=1)]) -> dict:
        """The accepted source, the committed effect, where they differ, and every review for one exception."""
        if evidence is None:
            raise ToolError("the ledger is not configured")
        found = evidence.for_exception(exception_id)
        if found is None:
            raise ToolError(f"no exception {exception_id}")
        return found

    @server.custom_route("/health", methods=["GET"])
    async def health(_: Request) -> JSONResponse:
        return JSONResponse({"status": "ok"})

    @server.custom_route("/metrics", methods=["GET"])
    async def metrics(_: Request) -> Response:
        return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})

    return server


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    s = McpSettings()
    # Hosts are fixed by the container network, so the browser-oriented origin check is not needed here.
    create_server(s).run(
        transport="http", host="0.0.0.0", port=s.mcp_port, stateless_http=True, host_origin_protection=False
    )


if __name__ == "__main__":
    main()
