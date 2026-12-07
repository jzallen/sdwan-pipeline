from __future__ import annotations

import json
from collections.abc import Iterator
from unittest.mock import MagicMock, Mock, call

import confluent_kafka
import pytest
from confluent_kafka import KafkaError
from confluent_kafka import Producer as KafkaProducer

from sdwan_orchestration.network_events.publisher import (
    BatchDeliveryContext,
    NetworkEventsPublisher,
    NetworkEventsPublishError,
    producer_config,
)
from sdwan_orchestration.network_events.schemas import NetworkEventRecord

TOPIC = "network-events"


def _record(serial_number: str) -> NetworkEventRecord:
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
    # Fully enriched: a vendor device listed in the company inventory.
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
    # Sparse: a vendor device not in the inventory, so no company or circuits.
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
    producer = Mock()
    delivery_context_factory = MagicMock()
    report_delivery = delivery_context_factory.return_value.__enter__.return_value

    NetworkEventsPublisher(
        lambda: producer, TOPIC, delivery_context_factory=delivery_context_factory
    ).publish([matched_record, unmatched_record])

    assert producer.produce.call_args_list == [
        call(
            "network-events",
            key="SIM-1-00021",
            value=json.dumps(matched_record),
            on_delivery=report_delivery,
        ),
        call(
            "network-events",
            key="SIM-1-00099",
            value=json.dumps(unmatched_record),
            on_delivery=report_delivery,
        ),
    ]


def test_publish__a_batch_of_records__builds_produces_and_flushes_inside_one_delivery_context() -> (
    None
):
    """Checks the order of calls across two mocks, not just that each was called.

    `attach_mock` makes the producer factory, the producer and the delivery
    context children of `call_stack_spy`, so every call to any of them,
    including the context's `__enter__` and `__exit__`, lands in one ordered
    `mock_calls` list. Comparing that list shows the producer is built, each
    record produced and the batch flushed after the context is entered and
    before it is left.
    """
    call_stack_spy = Mock()
    producer = Mock()
    producer_factory = Mock(return_value=producer)
    delivery_context_factory = MagicMock()
    call_stack_spy.attach_mock(producer_factory, "producer_factory")
    call_stack_spy.attach_mock(producer, "producer")
    call_stack_spy.attach_mock(delivery_context_factory, "delivery_context_factory")
    report_delivery = delivery_context_factory.return_value.__enter__.return_value

    NetworkEventsPublisher(
        producer_factory, TOPIC, delivery_context_factory=delivery_context_factory
    ).publish([_record("SIM-1-00001"), _record("SIM-1-00002")])

    assert call_stack_spy.mock_calls == [
        call.delivery_context_factory("network-events", 2),
        call.delivery_context_factory().__enter__(),
        call.producer_factory(),
        call.producer.produce(
            "network-events",
            key="SIM-1-00001",
            value=json.dumps(_record("SIM-1-00001")),
            on_delivery=report_delivery,
        ),
        call.producer.produce(
            "network-events",
            key="SIM-1-00002",
            value=json.dumps(_record("SIM-1-00002")),
            on_delivery=report_delivery,
        ),
        call.producer.flush(30.0),
        call.delivery_context_factory().__exit__(None, None, None),
    ]


def test_publish__the_delivery_context_raises_on_exit__raises_that_error() -> None:
    failure = Exception("delivery failed")
    delivery_context_factory = MagicMock()
    delivery_context_factory.return_value.__exit__.side_effect = failure
    publisher = NetworkEventsPublisher(
        Mock(), TOPIC, delivery_context_factory=delivery_context_factory
    )

    with pytest.raises(Exception) as raised:
        publisher.publish([_record("SIM-1-00001"), _record("SIM-1-00002")])

    assert raised.value is failure


def test_publish__an_empty_batch__builds_no_producer_and_opens_no_context() -> None:
    producer_factory = Mock()
    delivery_context_factory = MagicMock()

    NetworkEventsPublisher(
        producer_factory, TOPIC, delivery_context_factory=delivery_context_factory
    ).publish([])

    assert (producer_factory.mock_calls, delivery_context_factory.mock_calls) == ([], [])


class DrawOnceBatch:
    """A sized batch that can be drawn once, as `NetworkEventGenerator` is used."""

    def __init__(self, records: list[NetworkEventRecord]) -> None:
        self._records = records
        self.draws = 0

    def __len__(self) -> int:
        return len(self._records)

    def __iter__(self) -> Iterator[NetworkEventRecord]:
        self.draws += 1
        if self.draws > 1:
            raise AssertionError("the batch was drawn twice")
        yield from self._records


def test_publish__a_batch_drawn_one_record_at_a_time__produces_each_record_once() -> (
    None
):
    producer = Mock()
    delivery_context_factory = MagicMock()
    batch = DrawOnceBatch([_record("SIM-1-00001"), _record("SIM-1-00002")])

    NetworkEventsPublisher(
        lambda: producer, TOPIC, delivery_context_factory=delivery_context_factory
    ).publish(batch)

    report_delivery = delivery_context_factory.return_value.__enter__.return_value
    assert producer.mock_calls == [
        call.produce(
            "network-events",
            key="SIM-1-00001",
            value=json.dumps(_record("SIM-1-00001")),
            on_delivery=report_delivery,
        ),
        call.produce(
            "network-events",
            key="SIM-1-00002",
            value=json.dumps(_record("SIM-1-00002")),
            on_delivery=report_delivery,
        ),
        call.flush(30.0),
    ]


def test_publish__an_empty_sized_batch__never_draws_it() -> None:
    batch = DrawOnceBatch([])

    NetworkEventsPublisher(Mock(), TOPIC, delivery_context_factory=MagicMock()).publish(
        batch
    )

    assert batch.draws == 0


def test_publish__default_context_and_a_producer_that_never_reports__raises() -> None:
    producer = Mock()
    publisher = NetworkEventsPublisher(lambda: producer, TOPIC)

    with pytest.raises(NetworkEventsPublishError) as raised:
        publisher.publish([_record("SIM-1-00001"), _record("SIM-1-00002")])

    assert raised.value == NetworkEventsPublishError(
        topic="network-events",
        failed_count=2,
        record_count=2,
        cause="2 message(s) were still waiting to be sent when the flush timed out, "
        "so the broker never reported on them",
    )


def test_publish__default_context_and_a_producer_that_cannot_be_built__raises_publish_error() -> (
    None
):
    failure = Exception("cannot build producer")
    publisher = NetworkEventsPublisher(Mock(side_effect=failure), TOPIC)

    with pytest.raises(NetworkEventsPublishError) as raised:
        publisher.publish([_record("SIM-1-00001"), _record("SIM-1-00002")])

    assert (raised.value, raised.value.__cause__) == (
        NetworkEventsPublishError(
            topic="network-events",
            failed_count=2,
            record_count=2,
            cause="publishing stopped on Exception: cannot build producer",
        ),
        failure,
    )


def test_batch_delivery_context__every_record_acknowledged__exits_without_raising() -> (
    None
):
    with BatchDeliveryContext(TOPIC, 2) as report_delivery:
        report_delivery(error=None, message=None)
        report_delivery(error=None, message=None)


def test_batch_delivery_context__a_delivery_reports_an_error__raises_publish_error() -> None:
    with pytest.raises(NetworkEventsPublishError) as raised:
        with BatchDeliveryContext(TOPIC, 3) as report_delivery:
            report_delivery(error=None, message=None)
            report_delivery(error=KafkaError(KafkaError._MSG_TIMED_OUT), message=None)
            report_delivery(error=None, message=None)

    assert raised.value == NetworkEventsPublishError(
        topic="network-events",
        failed_count=1,
        record_count=3,
        cause='the first error was KafkaError{code=_MSG_TIMED_OUT,val=-192,str="Local: Message timed out"}',
    )


def test_batch_delivery_context__several_deliveries_report_errors__counts_all_and_names_the_first() -> (
    None
):
    with pytest.raises(NetworkEventsPublishError) as raised:
        with BatchDeliveryContext(TOPIC, 2) as report_delivery:
            report_delivery(error=KafkaError(KafkaError.NOT_ENOUGH_REPLICAS), message=None)
            report_delivery(error=KafkaError(KafkaError._MSG_TIMED_OUT), message=None)

    assert raised.value == NetworkEventsPublishError(
        topic="network-events",
        failed_count=2,
        record_count=2,
        cause='the first error was KafkaError{code=NOT_ENOUGH_REPLICAS,val=19,str="Broker: Not enough in-sync replicas"}',
    )


def test_batch_delivery_context__records_get_no_delivery_report__raises_naming_the_unreported_count() -> (
    None
):
    with pytest.raises(NetworkEventsPublishError) as raised:
        with BatchDeliveryContext(TOPIC, 3) as report_delivery:
            report_delivery(error=None, message=None)

    assert raised.value == NetworkEventsPublishError(
        topic="network-events",
        failed_count=2,
        record_count=3,
        cause="2 message(s) were still waiting to be sent when the flush timed out, "
        "so the broker never reported on them",
    )


def test_batch_delivery_context__the_block_raises__raises_publish_error_from_it() -> None:
    failure = BufferError("Local: Queue full")

    with pytest.raises(NetworkEventsPublishError) as raised:
        with BatchDeliveryContext(TOPIC, 3) as report_delivery:
            report_delivery(error=None, message=None)
            raise failure

    assert (raised.value, raised.value.__cause__) == (
        NetworkEventsPublishError(
            topic="network-events",
            failed_count=2,
            record_count=3,
            cause="publishing stopped on BufferError: Local: Queue full",
        ),
        failure,
    )


def test_batch_delivery_context__the_block_is_interrupted__lets_the_interrupt_through() -> (
    None
):
    with pytest.raises(KeyboardInterrupt):
        with BatchDeliveryContext(TOPIC, 2):
            raise KeyboardInterrupt


def test_producer_config__a_bootstrap_server__asks_for_all_acks_idempotence_and_a_message_timeout() -> (
    None
):
    assert producer_config("kafka.test:9093") == {
        "bootstrap.servers": "kafka.test:9093",
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": 25000,
    }


@pytest.fixture
def built_with(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, object]]:
    """The config of each producer built, through a real producer subclass,
    because a real producer does not expose its config."""
    configs: list[dict[str, object]] = []

    class SpyProducer(KafkaProducer):
        def __init__(self, config: dict[str, object]) -> None:
            configs.append(config)
            super().__init__(config)

    monkeypatch.setattr(confluent_kafka, "Producer", SpyProducer)
    return configs


def test_with_kafka_producer__a_bootstrap_server__builds_no_producer_until_publishing(
    built_with: list[dict[str, object]],
) -> None:
    NetworkEventsPublisher.with_kafka_producer(
        bootstrap_servers="kafka.test:9093", topic=TOPIC
    )

    assert built_with == []


def test_with_kafka_producer__a_bootstrap_server__builds_a_kafka_producer_with_the_publisher_config(
    built_with: list[dict[str, object]],
) -> None:
    publisher = NetworkEventsPublisher.with_kafka_producer(
        bootstrap_servers="kafka.test:9093", topic=TOPIC
    )

    producer = publisher._producer_factory()

    assert (isinstance(producer, KafkaProducer), built_with) == (
        True,
        [
            {
                "bootstrap.servers": "kafka.test:9093",
                "acks": "all",
                "enable.idempotence": True,
                "message.timeout.ms": 25000,
            }
        ],
    )
