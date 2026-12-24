"""One-shot release job: create topics, pin subject compatibility and register every contract version.

Run it from CI/CD. Applications have auto-registration switched off.
"""

import argparse
import json
from pathlib import Path

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.common.schema_registry_client import ServerConfig

from .contracts import schema_text


def create_topics(admin: AdminClient, topics: dict[str, int], replication: int) -> None:
    config = {"min.insync.replicas": str(max(1, replication - 1)), "retention.ms": str(14 * 24 * 3600 * 1000)}
    wanted = [NewTopic(name, partitions, replication, config=config) for name, partitions in topics.items()]
    for name, future in admin.create_topics(wanted).items():
        try:
            future.result(30)
            print(f"created {name}")
        except KafkaException as e:
            if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


def register(registry: SchemaRegistryClient, contracts_dir: Path) -> None:
    catalog = json.loads((contracts_dir / "catalog.json").read_text())
    for subject, versions in catalog["subjects"].items():
        registry.set_config(subject, ServerConfig(compatibility=catalog["compatibility"]))
        for contract in versions:
            # The registry rejects an incompatible version here, before any producer can use it.
            schema_id = registry.register_schema(subject, Schema(schema_text(contracts_dir, contract), "AVRO"))
            print(f"{subject}: {contract} -> id {schema_id}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", required=True)
    parser.add_argument("--registry", required=True)
    parser.add_argument("--contracts", type=Path, required=True)
    parser.add_argument("--replication", type=int, default=3)
    args = parser.parse_args()
    topics = json.loads((args.contracts / "catalog.json").read_text())["topics"]
    create_topics(AdminClient({"bootstrap.servers": args.bootstrap}), topics, args.replication)
    register(SchemaRegistryClient({"url": args.registry}), args.contracts)


if __name__ == "__main__":
    main()
