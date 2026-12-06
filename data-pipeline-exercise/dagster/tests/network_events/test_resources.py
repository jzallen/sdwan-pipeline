"""What the Dagster resource hands the producer it builds.

`confluent_kafka.Producer` is replaced with a recording fake, so a test sees
the settings the resource built its producer with and the topic it produced
to, without a broker.
"""

from __future__ import annotations

import confluent_kafka
import pytest

from sdwan_orchestration.network_events.resources import NetworkEventsPublisherResource
from sdwan_orchestration.network_events.schemas import NetworkEventRecord


class RecordingProducer:
    """A confluent-kafka `Producer` that acknowledges every message."""

    def __init__(self, config: dict[str, object]) -> None:
        self.config = config
        self.produced: list[tuple[str, str]] = []
        self._pending: list[object] = []

    def produce(self, topic: str, *, key: str, value: str, on_delivery: object) -> None:
        self.produced.append((topic, key))
        self._pending.append(on_delivery)

    def flush(self, timeout: float) -> int:
        for on_delivery in self._pending:
            on_delivery(None, None)
        self._pending = []
        return 0


@pytest.fixture
def producers(monkeypatch: pytest.MonkeyPatch) -> list[RecordingProducer]:
    built: list[RecordingProducer] = []

    def build(config: dict[str, object]) -> RecordingProducer:
        producer = RecordingProducer(config)
        built.append(producer)
        return producer

    monkeypatch.setattr(confluent_kafka, "Producer", build)
    return built


RECORD: NetworkEventRecord = {
    "schemaVersion": 1,
    "serialNumber": "SIM-1-00021",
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


def test_publish__configured_bootstrap_and_topic__produces_there_with_those_settings(
    producers: list[RecordingProducer],
) -> None:
    NetworkEventsPublisherResource(
        bootstrap_servers="kafka.test:9093", topic="network-events-test"
    ).publish([RECORD])

    assert [(p.config, p.produced) for p in producers] == [
        (
            {
                "bootstrap.servers": "kafka.test:9093",
                "acks": "all",
                "enable.idempotence": True,
                "message.timeout.ms": 25000,
            },
            [("network-events-test", "SIM-1-00021")],
        )
    ]


def test_publish__an_empty_batch__builds_no_producer(
    producers: list[RecordingProducer],
) -> None:
    NetworkEventsPublisherResource(bootstrap_servers="kafka.test:9093").publish([])

    assert producers == []
