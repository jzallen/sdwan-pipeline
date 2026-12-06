"""Publishes `NetworkEventRecord`s to `network-events` as they are, keyed by
`serialNumber` so each edge's readings stay in order on the topic."""

from __future__ import annotations

import json
from types import TracebackType
from typing import Protocol

import confluent_kafka

from sdwan_orchestration.network_events.schemas import NetworkEventRecord

MESSAGE_TIMEOUT_SECONDS = 25.0
"""Kept below `FLUSH_TIMEOUT_SECONDS`, so every message has its delivery report
before the flush returns and no message lands after a batch has failed."""

FLUSH_TIMEOUT_SECONDS = 30.0


def producer_config(bootstrap_servers: str) -> dict[str, object]:
    """ADR-0001, "Producer settings"."""
    return {
        "bootstrap.servers": bootstrap_servers,
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": int(MESSAGE_TIMEOUT_SECONDS * 1000),
    }


class NetworkEventsPublishError(Exception):
    def __init__(
        self, topic: str, failed_count: int, record_count: int, cause: str
    ) -> None:
        super().__init__(
            f"Kafka did not acknowledge {failed_count} of {record_count} "
            f"records published to '{topic}' within {FLUSH_TIMEOUT_SECONDS:g} s: "
            f"{cause}. The records it did acknowledge are already on the topic, "
            f"so republishing this batch repeats them. Check KAFKA_BOOTSTRAP, "
            f"that the broker is reachable and that topic '{topic}' exists with "
            f"enough in-sync replicas for acks=all."
        )
        self.topic = topic
        self.failed_count = failed_count
        self.record_count = record_count
        self.cause = cause


class DeliveryReport(Protocol):
    def __call__(
        self, error: confluent_kafka.KafkaError | None, message: object
    ) -> None: ...


class Producer(Protocol):
    def produce(
        self, topic: str, *, key: str, value: str, on_delivery: DeliveryReport
    ) -> None: ...

    def flush(self, timeout: float) -> int: ...


class ProducerFactory(Protocol):
    def __call__(self, config: dict[str, object]) -> Producer: ...


class BatchDeliveryContext:
    """Raises on exit unless every record of the batch was acknowledged.

    Flush inside the block: `confluent_kafka` runs the delivery callbacks
    during the flush. A record with no report counts as failed, so a block
    that times out or forgets to flush fails rather than passes.
    """

    def __init__(self, topic: str, record_count: int) -> None:
        self._topic = topic
        self._record_count = record_count
        self._acknowledged = 0
        self._errors: list[confluent_kafka.KafkaError] = []

    def __enter__(self) -> DeliveryReport:
        def report_delivery(
            error: confluent_kafka.KafkaError | None, message: object
        ) -> None:
            if error is None:
                self._acknowledged += 1
            else:
                self._errors.append(error)

        return report_delivery

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if exc_type is not None:
            return
        failed_count = self._record_count - self._acknowledged
        if failed_count == 0:
            return
        raise NetworkEventsPublishError(
            self._topic, failed_count, self._record_count, self._first_failure()
        )

    def _first_failure(self) -> str:
        if self._errors:
            return f"the first error was {self._errors[0]}"
        unreported = self._record_count - self._acknowledged
        return (
            f"{unreported} message(s) were still waiting to be sent when "
            "the flush timed out, so the broker never reported on them"
        )


class NetworkEventsPublisher:
    def __init__(self, producer: Producer, topic: str) -> None:
        self._producer = producer
        self._topic = topic

    @classmethod
    def over_kafka(
        cls,
        bootstrap_servers: str,
        topic: str,
        producer_factory: ProducerFactory | None = None,
    ) -> NetworkEventsPublisher:
        # Looked up at call time, not as the default, so a test can patch it.
        factory = producer_factory or confluent_kafka.Producer
        return cls(factory(producer_config(bootstrap_servers)), topic)

    def publish(self, records: list[NetworkEventRecord]) -> None:
        if not records:
            return
        with BatchDeliveryContext(self._topic, len(records)) as report_delivery:
            for record in records:
                self._producer.produce(
                    self._topic,
                    key=record["serialNumber"],
                    value=json.dumps(record),
                    on_delivery=report_delivery,
                )
            self._producer.flush(FLUSH_TIMEOUT_SECONDS)
