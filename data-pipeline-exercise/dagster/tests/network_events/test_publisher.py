from __future__ import annotations

import json
from unittest.mock import ANY, MagicMock, Mock, call

import pytest
from confluent_kafka import KafkaError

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
    delivery_context = MagicMock()
    report_delivery = delivery_context.return_value.__enter__.return_value

    NetworkEventsPublisher(producer, TOPIC, delivery_context=delivery_context).publish(
        [matched_record, unmatched_record]
    )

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


def test_publish__a_batch_of_records__produces_and_flushes_once_inside_one_delivery_context() -> (
    None
):
    """Checks the order of calls across two mocks, not just that each was called.

    `attach_mock` makes the producer and the delivery context children of
    `call_stack_spy`, so every call to either, including the context's
    `__enter__` and `__exit__`, lands in one ordered `mock_calls` list.
    Comparing that list shows each record is produced, and the batch flushed,
    after the context is entered and before it is left.
    """
    call_stack_spy = Mock()
    producer = Mock()
    delivery_context = MagicMock()
    call_stack_spy.attach_mock(producer, "producer")
    call_stack_spy.attach_mock(delivery_context, "delivery_context")
    report_delivery = delivery_context.return_value.__enter__.return_value

    NetworkEventsPublisher(producer, TOPIC, delivery_context=delivery_context).publish(
        [_record("SIM-1-00001"), _record("SIM-1-00002")]
    )

    assert call_stack_spy.mock_calls == [
        call.delivery_context("network-events", 2),
        call.delivery_context().__enter__(),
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
        call.delivery_context().__exit__(None, None, None),
    ]


def test_publish__the_delivery_context_raises_on_exit__raises_that_error() -> None:
    failure = NetworkEventsPublishError(
        "network-events", 1, 2, "the first error was a timeout"
    )
    delivery_context = MagicMock()
    delivery_context.return_value.__exit__.side_effect = failure
    publisher = NetworkEventsPublisher(
        Mock(), TOPIC, delivery_context=delivery_context
    )

    with pytest.raises(NetworkEventsPublishError) as raised:
        publisher.publish([_record("SIM-1-00001"), _record("SIM-1-00002")])

    assert raised.value is failure


def test_publish__the_local_queue_fills_up__hands_the_error_to_the_context_without_flushing() -> (
    None
):
    call_stack_spy = Mock()
    producer = Mock()
    producer.produce.side_effect = BufferError("Local: Queue full")
    delivery_context = MagicMock()
    delivery_context.return_value.__exit__.return_value = False
    call_stack_spy.attach_mock(producer, "producer")
    call_stack_spy.attach_mock(delivery_context, "delivery_context")
    report_delivery = delivery_context.return_value.__enter__.return_value

    with pytest.raises(BufferError):
        NetworkEventsPublisher(
            producer, TOPIC, delivery_context=delivery_context
        ).publish([_record("SIM-1-00001"), _record("SIM-1-00002")])

    assert call_stack_spy.mock_calls == [
        call.delivery_context("network-events", 2),
        call.delivery_context().__enter__(),
        call.producer.produce(
            "network-events",
            key="SIM-1-00001",
            value=json.dumps(_record("SIM-1-00001")),
            on_delivery=report_delivery,
        ),
        call.delivery_context().__exit__(BufferError, ANY, ANY),
    ]


def test_publish__an_empty_batch__produces_nothing_and_opens_no_context() -> None:
    producer = Mock()
    delivery_context = MagicMock()

    NetworkEventsPublisher(producer, TOPIC, delivery_context=delivery_context).publish(
        []
    )

    assert (producer.mock_calls, delivery_context.mock_calls) == ([], [])


def test_publish__default_context_and_a_producer_that_never_reports__raises() -> None:
    publisher = NetworkEventsPublisher(Mock(), TOPIC)

    with pytest.raises(NetworkEventsPublishError) as raised:
        publisher.publish([_record("SIM-1-00001"), _record("SIM-1-00002")])

    assert (raised.value.failed_count, raised.value.record_count) == (2, 2)


def test_batch_delivery_context__every_record_acknowledged__exits_without_raising() -> (
    None
):
    with BatchDeliveryContext(TOPIC, 2) as report_delivery:
        report_delivery(None, None)
        report_delivery(None, None)


def test_batch_delivery_context__a_delivery_reports_an_error__raises_naming_it() -> None:
    with pytest.raises(NetworkEventsPublishError) as raised:
        with BatchDeliveryContext(TOPIC, 3) as report_delivery:
            report_delivery(None, None)
            report_delivery(KafkaError(KafkaError._MSG_TIMED_OUT), None)
            report_delivery(None, None)

    error = raised.value
    assert (error.topic, error.failed_count, error.record_count, error.cause) == (
        "network-events",
        1,
        3,
        'the first error was KafkaError{code=_MSG_TIMED_OUT,val=-192,str="Local: Message timed out"}',
    )


def test_batch_delivery_context__several_deliveries_report_errors__counts_all_and_names_the_first() -> (
    None
):
    with pytest.raises(NetworkEventsPublishError) as raised:
        with BatchDeliveryContext(TOPIC, 2) as report_delivery:
            report_delivery(KafkaError(KafkaError.NOT_ENOUGH_REPLICAS), None)
            report_delivery(KafkaError(KafkaError._MSG_TIMED_OUT), None)

    error = raised.value
    assert (error.failed_count, error.record_count, error.cause) == (
        2,
        2,
        'the first error was KafkaError{code=NOT_ENOUGH_REPLICAS,val=19,str="Broker: Not enough in-sync replicas"}',
    )


def test_batch_delivery_context__records_get_no_delivery_report__raises_naming_the_unreported_count() -> (
    None
):
    with pytest.raises(NetworkEventsPublishError) as raised:
        with BatchDeliveryContext(TOPIC, 3) as report_delivery:
            report_delivery(None, None)

    error = raised.value
    assert (error.topic, error.failed_count, error.record_count, error.cause) == (
        "network-events",
        2,
        3,
        "2 message(s) were still waiting to be sent when the flush timed out, "
        "so the broker never reported on them",
    )


def test_batch_delivery_context__the_block_raises__propagates_that_error_unchecked() -> (
    None
):
    with pytest.raises(BufferError):
        with BatchDeliveryContext(TOPIC, 2):
            raise BufferError("Local: Queue full")


def test_producer_config__a_bootstrap_server__asks_for_all_acks_idempotence_and_a_message_timeout() -> (
    None
):
    assert producer_config("kafka.test:9093") == {
        "bootstrap.servers": "kafka.test:9093",
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": 25000,
    }


def test_with_kafka_producer__a_bootstrap_server__builds_its_producer_from_that_config() -> (
    None
):
    producer_factory = Mock()

    NetworkEventsPublisher.with_kafka_producer(
        bootstrap_servers="kafka.test:9093",
        topic=TOPIC,
        producer_factory=producer_factory,
    )

    assert producer_factory.call_args_list == [
        call(
            {
                "bootstrap.servers": "kafka.test:9093",
                "acks": "all",
                "enable.idempotence": True,
                "message.timeout.ms": 25000,
            }
        )
    ]
