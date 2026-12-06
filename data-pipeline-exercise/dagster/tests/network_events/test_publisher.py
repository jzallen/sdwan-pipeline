from __future__ import annotations

import json
from unittest.mock import Mock, call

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
    context = BatchDeliveryContext(TOPIC, 2)
    context.report_delivery(None, None)
    context.report_delivery(None, None)

    NetworkEventsPublisher(
        producer, TOPIC, delivery_context=lambda topic, record_count: context
    ).publish([matched_record, unmatched_record])

    assert producer.produce.call_args_list == [
        call(
            "network-events",
            key="SIM-1-00021",
            value=json.dumps(matched_record),
            on_delivery=context.report_delivery,
        ),
        call(
            "network-events",
            key="SIM-1-00099",
            value=json.dumps(unmatched_record),
            on_delivery=context.report_delivery,
        ),
    ]


def test_publish__a_batch_of_records__opens_one_delivery_context_for_the_batch() -> None:
    context = BatchDeliveryContext(TOPIC, 2)
    context.report_delivery(None, None)
    context.report_delivery(None, None)
    delivery_context = Mock(return_value=context)

    NetworkEventsPublisher(Mock(), TOPIC, delivery_context=delivery_context).publish(
        [_record("SIM-1-00001"), _record("SIM-1-00002")]
    )

    assert delivery_context.call_args_list == [call("network-events", 2)]


def test_publish__a_batch_of_records__flushes_once_for_the_whole_batch() -> None:
    producer = Mock()
    context = BatchDeliveryContext(TOPIC, 3)
    for _ in range(3):
        context.report_delivery(None, None)

    NetworkEventsPublisher(
        producer, TOPIC, delivery_context=lambda topic, record_count: context
    ).publish([_record("SIM-1-00001"), _record("SIM-1-00002"), _record("SIM-1-00003")])

    assert producer.flush.call_args_list == [call(30.0)]


def test_publish__kafka_reports_a_failed_delivery__raises_naming_the_failed_count() -> (
    None
):
    context = BatchDeliveryContext(TOPIC, 3)
    context.report_delivery(None, None)
    context.report_delivery(KafkaError(KafkaError._MSG_TIMED_OUT), None)
    context.report_delivery(None, None)
    publisher = NetworkEventsPublisher(
        Mock(), TOPIC, delivery_context=lambda topic, record_count: context
    )

    with pytest.raises(NetworkEventsPublishError) as raised:
        publisher.publish(
            [_record("SIM-1-00001"), _record("SIM-1-00002"), _record("SIM-1-00003")]
        )

    error = raised.value
    assert (error.topic, error.failed_count, error.record_count, error.cause) == (
        "network-events",
        1,
        3,
        'the first error was KafkaError{code=_MSG_TIMED_OUT,val=-192,str="Local: Message timed out"}',
    )


def test_publish__records_get_no_delivery_report__raises_naming_the_failed_count() -> (
    None
):
    context = BatchDeliveryContext(TOPIC, 3)
    context.report_delivery(None, None)
    publisher = NetworkEventsPublisher(
        Mock(), TOPIC, delivery_context=lambda topic, record_count: context
    )

    with pytest.raises(NetworkEventsPublishError) as raised:
        publisher.publish(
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


def test_publish__default_context_and_a_producer_that_never_reports__raises() -> None:
    publisher = NetworkEventsPublisher(Mock(), TOPIC)

    with pytest.raises(NetworkEventsPublishError) as raised:
        publisher.publish([_record("SIM-1-00001"), _record("SIM-1-00002")])

    assert (raised.value.failed_count, raised.value.record_count) == (2, 2)


def test_publish__the_local_queue_fills_up__raises_the_queue_error_without_flushing() -> (
    None
):
    producer = Mock()
    producer.produce.side_effect = BufferError("Local: Queue full")
    publisher = NetworkEventsPublisher(producer, TOPIC)

    with pytest.raises(BufferError):
        publisher.publish([_record("SIM-1-00001"), _record("SIM-1-00002")])

    assert producer.flush.call_args_list == []


def test_publish__an_empty_batch__produces_nothing_and_raises_nothing() -> None:
    producer = Mock()
    delivery_context = Mock()

    NetworkEventsPublisher(producer, TOPIC, delivery_context=delivery_context).publish(
        []
    )

    assert (producer.mock_calls, delivery_context.mock_calls) == ([], [])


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
