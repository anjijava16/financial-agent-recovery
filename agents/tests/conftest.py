import os
import shutil
import socket
import subprocess
import threading
import time
import uuid
from pathlib import Path

import httpx
import pytest
import uvicorn
from confluent_kafka import Consumer, Producer
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from fastapi import FastAPI
from stub_model import create_stub

from recovery_agents.contracts import AvroCodec, OutEvent, schema_text
from recovery_agents.governance import Policy
from recovery_agents.mcp_server.server import McpSettings, create_server
from recovery_agents.settings import Settings

CONTRACTS = Path(__file__).parents[2] / "contracts"


class Bus:
    """librdkafka's in-process broker: real protocol, transactions and consumer groups, no Docker."""

    def __init__(self):
        self._owner = Producer({"bootstrap.servers": "mock", "test.mock.num.brokers": "1", "log_level": 0})
        self.bootstrap = str(next(iter(self._owner.list_topics(timeout=10).brokers.values()))).split("/")[0]
        self.producer = Producer({"bootstrap.servers": self.bootstrap})
        self.registry = SchemaRegistryClient.new_client({"url": f"mock://{uuid.uuid4()}"})
        self.codec = AvroCodec(self.registry, CONTRACTS)

    def register(self, topic: str, *contracts: str) -> None:
        for name in contracts:
            self.registry.register_schema(f"{topic}-value", Schema(schema_text(CONTRACTS, name), "AVRO"))

    def publish(self, event: OutEvent, headers=None) -> None:
        self.raw(event.topic, event.key, self.codec.encode(event), headers)

    def raw(self, topic: str, key: str, value: bytes, headers=None) -> None:
        self.producer.produce(topic, key=key, value=value, headers=headers)
        self.producer.flush(10)

    def read(self, topic: str, count: int, key: str | None = None, timeout: float = 60) -> list:
        """The first ``count`` records of a topic, optionally for one key (tests share the topics)."""
        consumer = Consumer(
            {
                "bootstrap.servers": self.bootstrap,
                "group.id": str(uuid.uuid4()),
                "auto.offset.reset": "earliest",
                "isolation.level": "read_committed",
            }
        )
        consumer.subscribe([topic])
        found, end = [], time.monotonic() + timeout
        try:
            while len(found) < count and time.monotonic() < end:
                message = consumer.poll(0.2)
                if message is not None and message.error() is None and key in (None, (message.key() or b"").decode()):
                    found.append(message)
        finally:
            consumer.close()
        return found

    def events(self, topic: str, count: int, key: str) -> list[dict]:
        return [self.codec.decode(topic, m.value()) for m in self.read(topic, count, key)]


TOPICS = ("accepted", "proposed", "reviewed", "outcome", "exception", "advisory")
SEED = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="  # the public test seed from the vectors


@pytest.fixture(scope="session")
def bus():
    bus = Bus()
    for name in TOPICS:
        bus.register(f"message.{name}", f"message.{name}.v1")
    for name in ("accepted", "proposed", "exception"):
        bus.raw(f"message.{name}", "warmup", b"not avro")  # creates the topic and doubles as a poison record
    return bus


GOVERNANCE = Path(__file__).parents[2] / "governance"
TOKENS = {role: f"{role}-token-0123456789" for role in ("planner", "validation", "risk", "exception")}


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def serve(app) -> str:
    port = free_port()
    server = uvicorn.Server(uvicorn.Config(app, port=port, log_level="error"))
    threading.Thread(target=server.run, daemon=True).start()
    while not server.started:
        time.sleep(0.05)
    return f"http://127.0.0.1:{port}"


@pytest.fixture(scope="session")
def opa_url():
    """The real policy engine when the binary is available, otherwise a stand-in with the same HTTP contract."""
    binary = os.environ.get("OPA_BIN") or shutil.which("opa")
    if binary is None:
        local, app = Policy(GOVERNANCE / "data.json", None), FastAPI()

        @app.post("/v1/data/authz/decision")
        def decision(body: dict) -> dict:
            allow, reason = local.allows(**body["input"])
            return {"result": {"allow": allow, "reason": reason}}

        yield serve(app)
        return
    port = free_port()
    files = [str(GOVERNANCE / "policy.rego"), str(GOVERNANCE / "data.json")]
    process = subprocess.Popen(
        [binary, "run", "--server", "--addr", f"127.0.0.1:{port}", *files], stderr=subprocess.DEVNULL
    )
    url = f"http://127.0.0.1:{port}"
    for _ in range(100):
        try:
            httpx.get(f"{url}/health")
            break
        except httpx.HTTPError:
            time.sleep(0.05)
    yield url
    process.terminate()


@pytest.fixture(scope="session")
def mcp_url(opa_url):
    s = McpSettings(mcp_tokens=TOKENS, opa_url=opa_url, evidence_db_url=os.environ.get("TEST_EVIDENCE_DB_URL"))
    return serve(create_server(s).http_app(stateless_http=True, host_origin_protection=False)) + "/mcp"


@pytest.fixture(scope="session")
def stub():
    app = create_stub()
    app.state.url = os.environ.get("TEST_MODEL_GATEWAY_URL") or f"{serve(app)}/v1"
    return app


@pytest.fixture
def settings(tmp_path):
    def make(role: str, **extra) -> Settings:
        base = {
            "agent_api_key": "test-key-0123456789", "recordings_dir": tmp_path, "exit_on_worker_failure": False,
            "actor": f"{role}-agent",
            "signing_key": SEED,
        }  # fmt: skip
        return Settings(_env_file=None, agent_role=role, **(base | extra))

    return make


@pytest.fixture
def live(settings, opa_url, mcp_url, stub):
    """Settings for a LIVE agent against the real MCP server and policy engine, and the stub model."""

    def make(role: str, **extra) -> Settings:
        base = {
            "decision_mode": "LIVE", "opa_url": opa_url, "mcp_url": mcp_url, "mcp_token": TOKENS[role],
            "model_gateway_url": stub.state.url, "model_gateway_key": os.environ.get("TEST_MODEL_GATEWAY_KEY", "stub"),
            "azure_openai_deployment": "gpt",
        }  # fmt: skip
        return settings(role, **(base | extra))

    return make
