"""Kafka access for the `network-events` topic.

Keeps the topic, the producer settings and the delivery bookkeeping out of the
Dagster assets, and hands a record on untouched: `schemas.NetworkEventRecord`
is already the contract's JSON, so a record travels as `json.dumps(record)`,
keyed by its `serialNumber` so every reading of one edge lands on the same
partition in the order it was published.

A batch is published whole or it fails: each record is produced once, the
batch is flushed once, and a record Kafka did not acknowledge inside the flush
timeout -- whether it reported an error or was still queued -- raises
`NetworkEventsPublishError` instead of letting a run report success for a
reading no consumer can read. The caller sees the failure, not a Kafka
callback: `confluent_kafka` hands delivery results to `on_delivery`, which
runs during the flush, so nothing of that protocol reaches a caller.

The producer is injected, so a test drives this with a double; `over_kafka()`
builds the real one from a bootstrap server list.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Protocol

import confluent_kafka

from sdwan_orchestration.network_events.schemas import NetworkEventRecord

MESSAGE_TIMEOUT_SECONDS = 25.0
"""How long the producer keeps trying to deliver one message before it reports
the message as failed. Shorter than the flush timeout, so every message of a
batch has its delivery report -- acknowledged or failed -- before `flush()`
returns, and a failed batch's count is exact rather than a guess about
messages that might still land later."""

FLUSH_TIMEOUT_SECONDS = 30.0
"""How long one batch may wait for the broker's acknowledgements. Bounded, so
an unreachable broker fails the run instead of blocking it forever, and longer
than `MESSAGE_TIMEOUT_SECONDS`, so the producer has given up on a message
before the flush gives up on the batch."""


def producer_config(bootstrap_servers: str) -> dict[str, object]:
    """The producer settings every publisher of this topic uses.

    `acks: all` waits for the in-sync replicas rather than the leader alone,
    and `enable.idempotence` lets the producer's own retries resend a record
    without writing it twice, so a retried reading does not reach a consumer
    as two readings. `message.timeout.ms` bounds those retries inside the
    flush timeout (see `MESSAGE_TIMEOUT_SECONDS`).
    """
    return {
        "bootstrap.servers": bootstrap_servers,
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": int(MESSAGE_TIMEOUT_SECONDS * 1000),
    }


class NetworkEventsPublishError(Exception):
    """Kafka did not acknowledge every record of a published batch."""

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
    """How `confluent_kafka` reports one message: an error, or `None` when the
    broker acknowledged it, together with the message it reports on."""

    def __call__(
        self, error: confluent_kafka.KafkaError | None, message: object
    ) -> None: ...


class Producer(Protocol):
    """The two calls this publisher makes on a confluent-kafka `Producer`."""

    def produce(
        self, topic: str, *, key: str, value: str, on_delivery: DeliveryReport
    ) -> None: ...

    def flush(self, timeout: float) -> int: ...


class ProducerFactory(Protocol):
    """How a `Producer` is built from its settings. `confluent_kafka.Producer`
    satisfies it."""

    def __call__(self, config: dict[str, object]) -> Producer: ...


class NetworkEventsPublisher:
    """Publishes finished records to one topic over one producer.

    It reshapes nothing: what `network_events.enrichment` produced is what a
    consumer reads. The producer is given, so the same publisher serves the
    real broker and a test double.
    """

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
        """A publisher over a producer built with `producer_config()`.

        Without a `producer_factory`, `confluent_kafka.Producer` builds it,
        looked up at call time so a test can patch it.
        """
        factory = producer_factory or confluent_kafka.Producer
        return cls(factory(producer_config(bootstrap_servers)), topic)

    def publish(self, records: list[NetworkEventRecord]) -> None:
        """Puts every record on the topic, or raises
        `NetworkEventsPublishError`.

        One flush covers the whole batch, so the broker's acknowledgements are
        waited for once instead of once per record. An empty batch has nothing
        to send and nothing to wait for, so it reaches Kafka not at all.
        """
        if not records:
            return
        with self._confirmed_batch(len(records)) as report_delivery:
            for record in records:
                self._producer.produce(
                    self._topic,
                    key=record["serialNumber"],
                    value=json.dumps(record),
                    on_delivery=report_delivery,
                )

    @contextmanager
    def _confirmed_batch(self, record_count: int) -> Iterator[DeliveryReport]:
        """The delivery report callback for one batch, checked on exit.

        The callback only records the errors Kafka reports. Leaving the block
        flushes the batch once, which is when `confluent_kafka` runs the
        callbacks, then raises `NetworkEventsPublishError` if any record was
        not acknowledged. If the block itself raises, that error propagates
        and nothing is flushed or checked.

        Two things leave a record unacknowledged: a delivery report carrying
        an error, and a message still queued when the flush timeout ran out,
        whose report never arrived. Kafka reports every message exactly once,
        and `MESSAGE_TIMEOUT_SECONDS` makes that report arrive inside the
        flush, so the second case is a safety net: it only counts if the
        producer misses its own message timeout.
        """
        errors: list[confluent_kafka.KafkaError] = []

        def report_delivery(
            error: confluent_kafka.KafkaError | None, message: object
        ) -> None:
            # `message` is part of Kafka's callback signature. Nothing reads
            # it: the error names what failed, and the batch fails as a whole.
            if error is not None:
                errors.append(error)

        yield report_delivery

        still_queued = self._producer.flush(FLUSH_TIMEOUT_SECONDS)
        failed_count = len(errors) + still_queued
        if failed_count == 0:
            return
        if errors:
            cause = f"the first error was {errors[0]}"
        else:
            cause = (
                f"{still_queued} message(s) were still waiting to be sent when "
                "the flush timed out, so the broker never reported on them"
            )
        raise NetworkEventsPublishError(
            self._topic, failed_count, record_count, cause
        )
