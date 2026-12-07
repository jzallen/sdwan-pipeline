"""Publishes `NetworkEventRecord`s to `network-events` as they are, keyed by
`serialNumber` so each edge's readings stay in order on the topic."""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager
from types import TracebackType
from typing import Protocol

import confluent_kafka

from sdwan_orchestration.network_events.schemas import NetworkEventRecord

MESSAGE_TIMEOUT_SECONDS = 25.0
"""Kept below `FLUSH_TIMEOUT_SECONDS`, so every message has its delivery report
before the flush returns and no message lands after a batch has failed."""

FLUSH_TIMEOUT_SECONDS = 30.0


def producer_config(bootstrap_servers: str) -> dict[str, object]:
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

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, NetworkEventsPublishError):
            return NotImplemented
        return self._fields() == other._fields()

    # Defining __eq__ alone would set __hash__ to None and make the error
    # unhashable.
    def __hash__(self) -> int:
        return hash(self._fields())

    def _fields(self) -> tuple[str, int, int, str]:
        return (self.topic, self.failed_count, self.record_count, self.cause)


type DeliveryError = confluent_kafka.KafkaError
"""The errors a delivery report can carry. Widen this union, e.g.
`confluent_kafka.KafkaError | OtherClientError`, to publish through another
producer."""


class DeliveryReport(Protocol):
    def __call__(
        self, error: DeliveryError | None, message: object
    ) -> None: ...


class Producer(Protocol):
    def produce(
        self, topic: str, *, key: str, value: str, on_delivery: DeliveryReport
    ) -> None: ...

    def flush(self, timeout: float) -> int: ...


ProducerFactory = Callable[[], Producer]


class RecordBatch(Protocol):
    """A batch that knows its size before it is drawn.

    `NetworkEventGenerator` is one: it builds each record as it is drawn, so a
    batch is never held in memory whole. A list is one too.
    """

    def __len__(self) -> int: ...

    def __iter__(self) -> Iterator[NetworkEventRecord]: ...


class BatchDeliveryContext:
    """Raises on exit unless every record of the batch was acknowledged.

    Flush inside the block: `confluent_kafka` runs the delivery callbacks
    during the flush. A record with no report counts as failed, so a block
    that times out or forgets to flush fails rather than passes. An exception
    raised in the block is re-raised as `NetworkEventsPublishError`, chained to
    it, since which records reached Kafka can no longer be known.
    """

    def __init__(self, topic: str, record_count: int) -> None:
        self._topic = topic
        self._record_count = record_count
        self._acknowledged = 0
        self._errors: list[DeliveryError] = []

    def report_delivery(
        self, error: DeliveryError | None, message: object
    ) -> None:
        if error is None:
            self._acknowledged += 1
        else:
            self._errors.append(error)

    def __enter__(self) -> DeliveryReport:
        return self.report_delivery

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if exc is not None and not isinstance(exc, Exception):
            return
        failed_count = self._record_count - self._acknowledged
        if exc is None and failed_count == 0:
            return
        raise NetworkEventsPublishError(
            self._topic, failed_count, self._record_count, self._first_failure(exc)
        ) from exc

    def _first_failure(self, exc: BaseException | None) -> str:
        if exc is not None:
            return f"publishing stopped on {type(exc).__name__}: {exc}"
        if self._errors:
            return f"the first error was {self._errors[0]}"
        unreported = self._record_count - self._acknowledged
        return (
            f"{unreported} message(s) were still waiting to be sent when "
            "the flush timed out, so the broker never reported on them"
        )


DeliveryContextFactory = Callable[[str, int], AbstractContextManager[DeliveryReport]]
"""Builds the context for one batch from the topic and the record count."""


class NetworkEventsPublisher:
    def __init__(
        self,
        producer_factory: ProducerFactory,
        topic: str,
        delivery_context_factory: DeliveryContextFactory = BatchDeliveryContext,
    ) -> None:
        self._producer_factory = producer_factory
        self._topic = topic
        self._delivery_context_factory = delivery_context_factory

    @classmethod
    def with_kafka_producer(
        cls,
        bootstrap_servers: str,
        topic: str,
    ) -> NetworkEventsPublisher:
        return cls(
            lambda: confluent_kafka.Producer(producer_config(bootstrap_servers)),
            topic,
        )

    def publish(self, records: RecordBatch) -> None:
        """Produce each record as it is drawn, then flush once.

        The size is read before drawing, so an empty batch opens no
        connection. A record that fails to build stops the batch inside the
        delivery context, which raises `NetworkEventsPublishError` from it.
        """
        if not len(records):
            return
        delivery_context = self._delivery_context_factory(self._topic, len(records))
        with delivery_context as report_delivery:
            producer = self._producer_factory()
            for record in records:
                producer.produce(
                    self._topic,
                    key=record["serialNumber"],
                    value=json.dumps(record),
                    on_delivery=report_delivery,
                )
            producer.flush(FLUSH_TIMEOUT_SECONDS)
