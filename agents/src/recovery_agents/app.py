"""FastAPI process that hosts one agent role."""

import hmac
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from confluent_kafka.schema_registry import SchemaRegistryClient
from fastapi import Depends, FastAPI, Header, HTTPException, Response
from fastapi.concurrency import run_in_threadpool
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel

from .contracts import AvroCodec
from .governance import Policy
from .graphs import prompt_version
from .handlers import build_handlers
from .messaging import Worker
from .runtime import AgentRuntime
from .settings import Settings
from .skills import load_skills
from .tracing import configure_tracing


class DryRun(BaseModel):
    topic: str
    key: str
    event: dict


def create_app(settings: Settings | None = None, registry: SchemaRegistryClient | None = None) -> FastAPI:
    s = settings or Settings()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        provider = configure_tracing(s)
        client = registry or SchemaRegistryClient({"url": s.schema_registry_url})
        policy = Policy(s.governance_file, s.opa_url)
        app.state.runtime = AgentRuntime(s, policy)
        app.state.handlers = build_handlers(s, app.state.runtime)
        app.state.worker = Worker(s, AvroCodec(client, s.contracts_dir), policy, app.state.handlers)
        app.state.worker.start()
        try:
            yield
        finally:
            await run_in_threadpool(app.state.worker.stop)
            app.state.runtime.close()
            if provider is not None:
                provider.shutdown()

    app = FastAPI(title=f"{s.agent_role} agent", version="0.1.0", lifespan=lifespan)

    def authorised(x_api_key: str = Header(default="")) -> None:
        if not hmac.compare_digest(x_api_key.encode(), s.agent_api_key.get_secret_value().encode()):
            raise HTTPException(401)

    @app.get("/health/live")
    def live() -> dict:
        if not app.state.worker.alive:
            raise HTTPException(503, "worker stopped")
        return {"status": "ok"}

    @app.get("/health/ready")
    def ready() -> dict:
        if not app.state.worker.ready:
            raise HTTPException(503, "worker not ready")
        return {"status": "ok", "role": s.agent_role, "decisionMode": s.decision_mode}

    @app.get("/metrics")
    def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.get("/v1/agent", dependencies=[Depends(authorised)])
    async def agent() -> dict:
        """What this agent is made of: models, tools it is granted, skills, budgets and prompt version."""
        runtime, tools, skills = app.state.runtime, [], load_skills(s.skills_dir / s.agent_role)
        if s.decision_mode == "LIVE":
            async with runtime.tools() as granted:
                tools = [{"name": t.name, "description": t.description} for t in granted]
        return {
            "role": s.agent_role,
            "decisionMode": s.decision_mode,
            "promptVersion": prompt_version(s),
            "models": runtime.describe(),
            "limits": vars(runtime.limits),
            "tools": tools,
            "skills": [{"name": k.name, "description": k.description} for k in skills],
        }

    @app.post("/v1/dry-run", dependencies=[Depends(authorised)])
    def dry_run(body: DryRun) -> list[dict]:
        """Run the agent on one event without publishing. LIVE mode does call the model."""
        handler = app.state.handlers.get(body.topic)
        if handler is None:
            raise HTTPException(404, f"{s.agent_role} does not consume {body.topic}")
        try:
            events = handler(body.key, body.event)
        except (KeyError, ValueError, LookupError) as e:
            raise HTTPException(422, f"{type(e).__name__}: {e}") from e
        # A signed review is authority to commit, so this endpoint must never hand one out.
        return [
            {"topic": e.topic, "contract": e.contract, "value": {k: v for k, v in e.value.items() if k != "signature"}}
            for e in events
        ]

    return app
