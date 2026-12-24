"""Avro contracts and Confluent wire format."""

import json
from dataclasses import dataclass
from functools import cache
from pathlib import Path

from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

ACCEPTED, PROPOSED, REVIEWED = "message.accepted", "message.proposed", "message.reviewed"
EXCEPTION, ADVISORY = "message.exception", "message.advisory"


@dataclass(frozen=True)
class OutEvent:
    topic: str
    key: str
    contract: str
    value: dict


@cache
def schema_text(contracts_dir: Path, contract: str) -> str:
    return json.dumps(json.loads((contracts_dir / "avro" / f"{contract}.avsc").read_text()))


class AvroCodec:
    """Confluent-framed Avro. Schemas must already be registered."""

    def __init__(self, registry: SchemaRegistryClient, contracts_dir: Path):
        self._registry = registry
        self._dir = contracts_dir
        self._writers: dict[str, AvroSerializer] = {}
        self._reader = AvroDeserializer(registry)

    def encode(self, event: OutEvent) -> bytes:
        writer = self._writers.get(event.contract)
        if writer is None:
            writer = AvroSerializer(
                self._registry, schema_text(self._dir, event.contract), conf={"auto.register.schemas": False}
            )
            self._writers[event.contract] = writer
        return writer(event.value, SerializationContext(event.topic, MessageField.VALUE))

    def decode(self, topic: str, payload: bytes) -> dict:
        value = self._reader(payload, SerializationContext(topic, MessageField.VALUE))
        if value is None:
            raise ValueError("tombstones are not part of this contract")
        return value
