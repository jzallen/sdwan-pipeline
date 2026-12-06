from __future__ import annotations

from unittest.mock import Mock, call

import pytest

from sdwan_orchestration.network_events import resources
from sdwan_orchestration.network_events.resources import NetworkEventsPublisherResource
from sdwan_orchestration.network_events.schemas import NetworkEventRecord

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


@pytest.fixture
def publisher_class(monkeypatch: pytest.MonkeyPatch) -> Mock:
    publisher_class = Mock()
    monkeypatch.setattr(resources, "NetworkEventsPublisher", publisher_class)
    return publisher_class


def test_publish__configured_bootstrap_and_topic__publishes_through_a_publisher_built_with_them(
    publisher_class: Mock,
) -> None:
    NetworkEventsPublisherResource(
        bootstrap_servers="kafka.test:9093", topic="network-events-test"
    ).publish([RECORD])

    assert publisher_class.mock_calls == [
        call.with_kafka_producer(
            bootstrap_servers="kafka.test:9093", topic="network-events-test"
        ),
        call.with_kafka_producer().publish([RECORD]),
    ]


def test_publish__an_empty_batch__builds_no_publisher(publisher_class: Mock) -> None:
    NetworkEventsPublisherResource(bootstrap_servers="kafka.test:9093").publish([])

    assert publisher_class.mock_calls == []
