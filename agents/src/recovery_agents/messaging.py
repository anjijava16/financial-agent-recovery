"""Kafka worker: read one event, run the agent, publish the result and commit the offset atomically."""

import logging
import os
import signal
import threading
import time
from collections.abc import Callable

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, Producer, TopicPartition
from opentelemetry import propagate, trace
from prometheus_client import Counter, Histogram

from .contracts import AvroCodec, OutEvent
from .governance import Policy, PolicyDenied
from .settings import Settings

log = logging.getLogger(__name__)
tracer = trace.get_tracer(__name__)

EVENTS = Counter("agent_events_total", "Input events by result", ["role", "topic", "result"])
LATENCY = Histogram(
    "agent_handler_seconds",
    "Agent processing time",
    ["role", "topic"],
    buckets=(0.05, 0.25, 1, 5, 15, 30, 60, 120, 300),
)
# Bad input or a missing recording will fail the same way every time, so retrying is pointless.
PERMANENT = (ValueError, KeyError, LookupError, TypeError, PolicyDenied)
MAX_POLL_MS = 1_800_000


def client_config(s: Settings) -> dict:
    config = {"bootstrap.servers": s.kafka_bootstrap_servers, "security.protocol": s.kafka_security_protocol}
    if s.kafka_sasl_mechanism:
        config |= {
            "sasl.mechanisms": s.kafka_sasl_mechanism,
            "sasl.username": s.kafka_sasl_username,
            "sasl.password": s.kafka_sasl_password.get_secret_value() if s.kafka_sasl_password else None,
        }
    return config


class Worker:
    """The model call happens before the transaction starts, so slow inference never holds one open.

    After a crash the model may be called again, but the published event keeps its ID and only one
    transaction commits.
    """

    def __init__(
        self,
        s: Settings,
        codec: AvroCodec,
        policy: Policy,
        handlers: dict[str, Callable[[str, dict], list[OutEvent]]],
    ):
        self._s = s
        self._policy = policy
        self._codec = codec
        self._handlers = handlers
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="kafka-worker", daemon=True)
        self.ready = False
        self.failure: BaseException | None = None

    def start(self) -> None:
        self._thread.start()

    def stop(self, timeout: float = 120) -> None:
        self._stop.set()
        self._thread.join(timeout)

    @property
    def alive(self) -> bool:
        return self._thread.is_alive() and self.failure is None

    def _run(self) -> None:
        consumer = producer = None
        try:
            base = client_config(self._s)
            group = f"agent.{self._s.agent_role}"
            producer = Producer(
                base
                | {
                    "transactional.id": f"{group}.{self._s.instance_id}",
                    "transaction.timeout.ms": 60_000,
                    "enable.idempotence": True,
                    "linger.ms": 5,
                }
            )
            producer.init_transactions(30)
            consumer = Consumer(
                base
                | {
                    "group.id": group,
                    "enable.auto.commit": False,
                    "auto.offset.reset": "earliest",
                    "isolation.level": "read_committed",
                    "max.poll.interval.ms": MAX_POLL_MS,
                }
            )
            consumer.subscribe(list(self._handlers))
            self.ready = True
            while not self._stop.is_set():
                message = consumer.poll(0.5)
                if message is None:
                    continue
                if message.error():
                    self._check(message.error())
                    continue
                self._process(consumer, producer, message)
        except BaseException as e:  # noqa: BLE001 - surfaced through the liveness probe
            log.exception("worker stopped")
            self.failure = e
            if self._s.exit_on_worker_failure:
                os.kill(os.getpid(), signal.SIGTERM)
        finally:
            self.ready = False
            if consumer is not None:
                consumer.close()
            if producer is not None:
                producer.flush(10)

    @staticmethod
    def _check(error: KafkaError) -> None:
        if error.fatal() or not (error.retriable() or error.code() == KafkaError._PARTITION_EOF):
            # Unknown topics appear while a cluster is still being provisioned.
            if error.code() in (
                KafkaError.UNKNOWN_TOPIC_OR_PART,
                KafkaError._ALL_BROKERS_DOWN,
                KafkaError._TRANSPORT,
            ):
                log.warning("kafka: %s", error)
                return
            raise KafkaException(error)
        log.warning("kafka: %s", error)

    def _process(self, consumer: Consumer, producer: Producer, message: Message) -> None:
        topic, role = message.topic(), self._s.agent_role
        headers = {k: v.decode() for k, v in message.headers() or [] if v and k in ("traceparent", "tracestate")}
        with tracer.start_as_current_span(
            f"{role} process {topic}", context=propagate.extract(headers), kind=trace.SpanKind.CONSUMER
        ) as span:
            span.set_attribute("messaging.destination.name", topic)
            span.set_attribute("agent.role", role)
            outgoing: list[OutEvent] | None = None
            error: Exception | None = None
            try:
                with LATENCY.labels(role, topic).time():
                    key = (message.key() or b"").decode()
                    if not key:
                        raise ValueError("event has no key")
                    outgoing = self._handle(topic, key, self._codec.decode(topic, message.value()))
            except Exception as e:  # noqa: BLE001 - every failure must reach the dead-letter topic
                log.exception("dead-lettering %s[%s]@%s", topic, message.partition(), message.offset())
                span.record_exception(e)
                error = e
            self._publish(consumer, producer, message, outgoing, error)
            EVENTS.labels(role, topic, "failed" if error else "ok").inc()

    def _handle(self, topic: str, key: str, value: dict) -> list[OutEvent]:
        for attempt in range(1, self._s.max_handler_attempts + 1):
            try:
                outgoing = self._handlers[topic](key, value)
                for event in outgoing:
                    self._policy.require(self._s.agent_role, "event.publish", event.topic)
                return outgoing
            except PERMANENT:
                raise
            except Exception:
                if attempt == self._s.max_handler_attempts or self._stop.wait(min(2**attempt, 30)):
                    raise
                log.warning("attempt %s failed, retrying", attempt, exc_info=True)
        raise AssertionError("unreachable")

    def _publish(self, consumer, producer, message, outgoing, error) -> None:
        trace_headers: dict[str, str] = {}
        propagate.inject(trace_headers)
        headers = [(k, v.encode()) for k, v in trace_headers.items()]
        # Serialise first: a contract error must dead-letter the input, not abort a transaction.
        records = []
        if error is None:
            try:
                records = [(e.topic, e.key.encode(), self._codec.encode(e), headers) for e in outgoing]
            except Exception as e:  # noqa: BLE001
                log.exception("output violates its contract")
                error = e
        if error is not None:
            origin = f"{message.topic()}[{message.partition()}]@{message.offset()}"
            detail = [("error-type", type(error).__name__.encode()), ("origin", origin.encode())]
            records = [(f"{message.topic()}.dlq", message.key(), message.value(), headers + detail)]
        position = [TopicPartition(message.topic(), message.partition(), message.offset() + 1)]
        for attempt in range(1, 6):
            try:
                producer.begin_transaction()
                for topic, key, value, head in records:
                    producer.produce(topic, key=key, value=value, headers=head)
                producer.send_offsets_to_transaction(position, consumer.consumer_group_metadata())
                producer.commit_transaction()
                return
            except KafkaException as e:
                failure = e.args[0]
                if failure.fatal() or not (failure.txn_requires_abort() or failure.retriable()) or attempt == 5:
                    raise
                log.warning("transaction attempt %s aborted: %s", attempt, failure)
                producer.abort_transaction()
                time.sleep(0.5 * attempt)
