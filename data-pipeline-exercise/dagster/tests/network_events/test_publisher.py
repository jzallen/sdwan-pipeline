"""What `NetworkEventsPublisher` promises the topic and its callers.

`FakeProducer` stands in for a confluent-kafka `Producer` and keeps the two
things a test asks about: the produce calls it received, in order, and the
flushes. It reports deliveries the way the real producer does -- during the
flush, through the `on_delivery` callback -- so a failed delivery and a flush
that times out are both reachable from a test without a broker.

A record travels as JSON, so each test decodes the produced value and compares
it to the record it published: the published value is the record, not a
reshaping of it.
"""

from __future__ import annotations

import json

import pytest
from confluent_kafka import KafkaError

from sdwan_orchestration.network_events.publisher import (
    FLUSH_TIMEOUT_SECONDS,
    NetworkEventsPublisher,
    NetworkEventsPublishError,
    producer_config,
)
from sdwan_orchestration.network_events.schemas import NetworkEventRecord

TOPIC = "network-events"


class FakeProducer:
    """The `produce` and `flush` of a confluent-kafka `Producer`.

    `failing_keys` are the record keys the broker refuses, each reported with
    a Kafka error. `undelivered` is how many of the produced messages are
    still queued when `flush` returns: those get no delivery report at all,
    as the real producer gives none for a message it never sent, and `flush`
    answers with their count. `full_queue_after` is how many messages the
    local queue takes before `produce` raises `BufferError`, as the real
    producer does when its queue is full.
    """

    def __init__(
        self,
        failing_keys: tuple[str, ...] = (),
        undelivered: int = 0,
        full_queue_after: int | None = None,
    ) -> None:
        self.produced: list[tuple[str, str, str]] = []
        self.flushes: list[float] = []
        self._failing_keys = set(failing_keys)
        self._undelivered = undelivered
        self._full_queue_after = full_queue_after
        self._pending: list[tuple[str, object]] = []

    def produce(self, topic: str, *, key: str, value: str, on_delivery: object) -> None:
        if len(self.produced) == self._full_queue_after:
            raise BufferError("Local: Queue full")
        self.produced.append((topic, key, value))
        self._pending.append((key, on_delivery))

    def flush(self, timeout: float) -> int:
        self.flushes.append(timeout)
        still_queued = min(self._undelivered, len(self._pending))
        sent = self._pending[: len(self._pending) - still_queued]
        self._pending = []
        for key, on_delivery in sent:
            on_delivery(self._delivery_error(key), f"message for {key}")
        return still_queued

    def _delivery_error(self, key: str) -> KafkaError | None:
        if key in self._failing_keys:
            return KafkaError(KafkaError._MSG_TIMED_OUT)
        return None


def _record(serial_number: str) -> NetworkEventRecord:
    """A contract-shaped record for one healthy, matched edge, so a test that
    is about keys, flushes or failures varies only the serial number."""
    return {
        "schemaVersion": 1,
        "serialNumber": serial_number,
        "host": "host_1",
        "observedAt": "2026-09-01T00:10:00Z",
        "edgeState": "CONNECTED",
        "edgeStateTime": "2026-08-31T23:00:00Z",
        "deviceStatus": "HEALTHY",
        "links": [],
        "inventoryMatched": False,
        "company": None,
        "runId": "11111111-1111-4111-8111-111111111111",
    }


def test_publish__a_batch_of_records__produces_each_record_once_keyed_by_serial_number() -> (
    None
):
    matched_record: NetworkEventRecord = {
        "schemaVersion": 1,
        "serialNumber": "SIM-1-00021",
        "host": "host_1",
        "observedAt": "2026-09-01T00:10:00Z",
        "edgeState": "CONNECTED",
        "edgeStateTime": "2026-08-31T23:00:00Z",
        "deviceStatus": "HEALTHY",
        "links": [
            {
                "interface": "GE1",
                "state": "STABLE",
                "lastActive": "2026-09-01T00:09:00Z",
                "linkStatus": "HEALTHY",
                "circuitId": "CKT-SIM-1-00021-GE1",
                "carrier": "Metro Fiber",
            }
        ],
        "inventoryMatched": True,
        "company": {
            "companyId": "C-CONTOSO",
            "companyName": "Contoso Logistics",
            "siteId": "SITE-1021",
            "siteName": "Dallas site 1021",
            "city": "Dallas",
            "region": "Texas",
            "utcOffsetHours": -5,
            "managementStatus": "Managed",
            "serviceTier": "Silver",
        },
        "runId": "11111111-1111-4111-8111-111111111111",
    }
    unmatched_record: NetworkEventRecord = {
        "schemaVersion": 1,
        "serialNumber": "SIM-1-00099",
        "host": "host_1",
        "observedAt": "2026-09-01T00:10:00Z",
        "edgeState": "OFFLINE",
        "edgeStateTime": "2026-08-30T12:00:00Z",
        "deviceStatus": "OUTAGE",
        "links": [],
        "inventoryMatched": False,
        "company": None,
        "runId": "11111111-1111-4111-8111-111111111111",
    }
    producer = FakeProducer()

    NetworkEventsPublisher(producer, TOPIC).publish([matched_record, unmatched_record])

    assert [
        (topic, key, json.loads(value)) for topic, key, value in producer.produced
    ] == [
        ("network-events", "SIM-1-00021", matched_record),
        ("network-events", "SIM-1-00099", unmatched_record),
    ]


def test_producer_config__a_bootstrap_server__asks_for_all_acks_idempotence_and_a_message_timeout() -> (
    None
):
    assert producer_config("kafka.test:9093") == {
        "bootstrap.servers": "kafka.test:9093",
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": 25000,
    }


def test_over_kafka__a_bootstrap_server__builds_its_producer_from_that_config() -> None:
    configs: list[dict[str, object]] = []

    def producer_factory(config: dict[str, object]) -> FakeProducer:
        configs.append(config)
        return FakeProducer()

    NetworkEventsPublisher.over_kafka(
        bootstrap_servers="kafka.test:9093",
        topic=TOPIC,
        producer_factory=producer_factory,
    )

    assert configs == [
        {
            "bootstrap.servers": "kafka.test:9093",
            "acks": "all",
            "enable.idempotence": True,
            "message.timeout.ms": 25000,
        }
    ]


def test_publish__a_batch_of_records__flushes_once_for_the_whole_batch() -> None:
    producer = FakeProducer()

    NetworkEventsPublisher(producer, TOPIC).publish(
        [_record("SIM-1-00001"), _record("SIM-1-00002"), _record("SIM-1-00003")]
    )

    assert producer.flushes == [FLUSH_TIMEOUT_SECONDS]


def test_publish__kafka_reports_a_failed_delivery__raises_naming_the_failed_count() -> (
    None
):
    producer = FakeProducer(failing_keys=("SIM-1-00002",))

    with pytest.raises(NetworkEventsPublishError) as raised:
        NetworkEventsPublisher(producer, TOPIC).publish(
            [_record("SIM-1-00001"), _record("SIM-1-00002"), _record("SIM-1-00003")]
        )

    error = raised.value
    assert (error.topic, error.failed_count, error.record_count, error.cause) == (
        "network-events",
        1,
        3,
        'the first error was KafkaError{code=_MSG_TIMED_OUT,val=-192,str="Local: Message timed out"}',
    )


def test_publish__flush_leaves_messages_undelivered__raises_naming_the_failed_count() -> (
    None
):
    producer = FakeProducer(undelivered=2)

    with pytest.raises(NetworkEventsPublishError) as raised:
        NetworkEventsPublisher(producer, TOPIC).publish(
            [_record("SIM-1-00001"), _record("SIM-1-00002"), _record("SIM-1-00003")]
        )

    error = raised.value
    assert (error.topic, error.failed_count, error.record_count, error.cause) == (
        "network-events",
        2,
        3,
        "2 message(s) were still waiting to be sent when the flush timed out, "
        "so the broker never reported on them",
    )


def test_publish__an_empty_batch__produces_nothing_and_raises_nothing() -> None:
    producer = FakeProducer()

    NetworkEventsPublisher(producer, TOPIC).publish([])

    assert (producer.produced, producer.flushes) == ([], [])


def test_publish__the_local_queue_fills_up__raises_the_queue_error_without_flushing() -> (
    None
):
    producer = FakeProducer(full_queue_after=1)

    with pytest.raises(BufferError):
        NetworkEventsPublisher(producer, TOPIC).publish(
            [_record("SIM-1-00001"), _record("SIM-1-00002")]
        )

    assert producer.flushes == []
