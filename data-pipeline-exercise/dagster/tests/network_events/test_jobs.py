"""What one poll run publishes, and which runs a tick asks for.

The run tests execute the real job against `dg.instance_for_test()`, so the
inventory the asset reads travels through the IO manager exactly as it does in
the deployment: the `company_inventory` asset is materialized first, and the
poll run loads what it stored. `PolledHostsVendorApi` refuses
`GET /company/inventory` outright, so a run that reads the inventory from the
route instead of from the asset fails the test that exercises it.

The schedule tests seed the instance with runs instead of starting them. A tick
only ever counts run records, so a stored run with a status and a `host` tag is
the whole input the schedule reads; a run the schedule started carries both
`dagster/partition` and `host`, which `_add_run` copies. The statuses seeded are the ones a
`dg.DagsterRun` takes without a remote job origin, which `QUEUED` requires; the
tick passes `RUNS_IN_FLIGHT` to one filter, so a status it holds is counted or
none is. (The deployment's default run coordinator never parks a run in
`QUEUED` anyway.)
"""

from datetime import datetime, timezone
from unittest import mock

import dagster as dg
import pytest

from sdwan_orchestration.inventory.assets import company_inventory
from sdwan_orchestration.network_events.jobs import (
    HOST_TAG,
    PARTITION_TAG,
    POLL_JOB_NAME,
    network_events_poll_job,
    network_events_poll_schedule,
    network_events_published,
)
from sdwan_orchestration.network_events.publisher import RecordBatch
from sdwan_orchestration.network_events.schemas import NetworkEventRecord
from sdwan_orchestration.vendor_api.errors import VendorApiUnreachable
from sdwan_orchestration.vendor_api.schemas import VendorDevicesResponse, VendorHost
from tests.conftest import MockVendorApi

TICK = datetime(2026, 3, 4, 9, 6, tzinfo=timezone.utc)
"""The time the daemon evaluates the tick, which the run keys carry."""

_CONSOLE_INFO_PREFIX = " - dagster - INFO - "
"""What Dagster's console handler writes before an INFO message of a tick."""

HOST_1_ENTRY: VendorHost = {
    "host": "host_1",
    "devicesPath": "/vendor/host_1/devices",
    "deviceCount": 2,
    "delayMinutes": 0,
}

HOST_1_DEVICES: VendorDevicesResponse = {
    "host": "host_1",
    "observedAt": "2026-03-04T09:05:00Z",
    "edges": [
        {
            "id": 1000021,
            "serialNumber": "SIM-1-00021",
            "name": "edge-21",
            "modelNumber": "edge610",
            "edgeState": "CONNECTED",
            "edgeStateTime": "2026-03-04T08:00:00Z",
            "lastContact": "2026-03-04T09:04:00Z",
            "serviceState": "IN_SERVICE",
            "logicalId": "LOGICAL-SIM-1-00021",
            "vendorSiteId": 21,
            "links": [
                {
                    "id": 5001,
                    "edgeId": 1000021,
                    "interface": "GE1",
                    "displayName": "Dallas primary",
                    "ipAddress": "203.0.113.21",
                    "state": "STABLE",
                    "vpnState": "STABLE",
                    "networkSide": "WAN",
                    "networkType": "ETHERNET",
                    "lastActive": "2026-03-04T09:04:30Z",
                }
            ],
        },
        {
            "id": 1000099,
            "serialNumber": "SIM-1-00099",
            "name": "edge-99",
            "modelNumber": "edge610",
            "edgeState": "OFFLINE",
            "edgeStateTime": "2026-03-04T07:30:00Z",
            "lastContact": "2026-03-04T07:29:00Z",
            "serviceState": "IN_SERVICE",
            "logicalId": "LOGICAL-SIM-1-00099",
            "vendorSiteId": 99,
            "links": [],
        },
    ],
}
"""One device the company inventory of `MockVendorApi` holds, and one it does
not, so a batch shows both an enriched and an unmatched reading."""


class FakeNetworkEventsPublisher:
    """`NetworkEventsPublisherResource.publish`, keeping each batch it is given.

    One list per call, drawn from the batch as the real publisher draws it, so
    a test sees how many times a run published as well as what it published.
    """

    def __init__(self) -> None:
        self.batches: list[list[NetworkEventRecord]] = []

    def publish(self, records: RecordBatch) -> None:
        self.batches.append(list(records))


class PolledHostsVendorApi(MockVendorApi):
    """The vendor API a poll run may call: the three polled hosts, no inventory.

    `fetch_company_inventory` raises, because a poll run reads the rows the
    `company_inventory` asset stored. `host_1` answers with two devices and
    `host_2` with none; a test that polls another host says what it answers.
    """

    def __init__(self) -> None:
        super().__init__()
        self.hosts_response = [
            HOST_1_ENTRY,
            {
                "host": "host_2",
                "devicesPath": "/vendor/host_2/devices",
                "deviceCount": 0,
                "delayMinutes": 0,
            },
            {
                "host": "host_3",
                "devicesPath": "/vendor/host_3/devices",
                "deviceCount": 0,
                "delayMinutes": 4,
            },
        ]
        self.host_devices_responses = {
            ("host_1",): HOST_1_DEVICES,
            ("host_2",): {
                "host": "host_2",
                "observedAt": "2026-03-04T09:05:00Z",
                "edges": [],
            },
        }

    def fetch_company_inventory(self) -> None:
        raise AssertionError(
            "a poll run must read the stored company_inventory asset, never "
            "GET /company/inventory"
        )


@pytest.fixture
def polled_vendor_api() -> PolledHostsVendorApi:
    return PolledHostsVendorApi()


@pytest.fixture
def publisher() -> FakeNetworkEventsPublisher:
    return FakeNetworkEventsPublisher()


def _logged_messages(console_output: str) -> list[str]:
    """The messages of the INFO lines Dagster's tick logger wrote to stderr.

    `context.log` is an `InstigationLogger`, a logger of its own that pytest's
    `caplog` never sees: it is built outside the logging registry, so it has no
    parent to propagate to and only its own console handler writes. What an
    operator reads in the tick's log is that handler's output, so the test
    reads it too, without its timestamp and level prefix.
    """
    return [
        line.split(_CONSOLE_INFO_PREFIX, 1)[1]
        for line in console_output.splitlines()
        if _CONSOLE_INFO_PREFIX in line
    ]


def _poll_definitions(
    polled_vendor_api: PolledHostsVendorApi, publisher: FakeNetworkEventsPublisher
) -> dg.Definitions:
    """The poll asset and its upstream inventory asset, on the fakes."""
    return dg.Definitions(
        assets=[company_inventory, network_events_published],
        jobs=[network_events_poll_job],
        schedules=[network_events_poll_schedule],
        resources={
            "vendor_api": polled_vendor_api,
            "network_events_publisher": publisher,
        },
    )


def _poll(
    instance: dg.DagsterInstance,
    inventory_vendor_api: MockVendorApi,
    polled_vendor_api: PolledHostsVendorApi,
    publisher: FakeNetworkEventsPublisher,
    host: str,
    raise_on_error: bool = True,
) -> dg.ExecuteInProcessResult:
    """Cache the inventory on this instance, then run one poll of `host`."""
    dg.materialize(
        [company_inventory],
        resources={"vendor_api": inventory_vendor_api},
        instance=instance,
    )
    return (
        _poll_definitions(polled_vendor_api, publisher)
        .resolve_job_def(POLL_JOB_NAME)
        .execute_in_process(
            partition_key=host, instance=instance, raise_on_error=raise_on_error
        )
    )


def _tick(instance: dg.DagsterInstance):
    """Evaluate one tick of the poll schedule against this instance's runs."""
    repository = _poll_definitions(
        PolledHostsVendorApi(), FakeNetworkEventsPublisher()
    ).get_repository_def()
    return network_events_poll_schedule.evaluate_tick(
        dg.build_schedule_context(
            instance=instance,
            scheduled_execution_time=TICK,
            repository_def=repository,
        )
    )


def _add_run(
    instance: dg.DagsterInstance,
    host: str,
    run_id: str,
    status: dg.DagsterRunStatus,
    job_name: str = POLL_JOB_NAME,
    tags: dict[str, str] | None = None,
) -> None:
    """A stored run of `host` in `status`, tagged as a scheduled poll by default."""
    instance.add_run(
        dg.DagsterRun(
            job_name=job_name,
            run_id=run_id,
            status=status,
            tags={PARTITION_TAG: host, HOST_TAG: host} if tags is None else tags,
        )
    )


def _requested(tick) -> list[tuple[str, str, str]]:
    """What each run request asks for: its partition, its host tag, its key."""
    return [
        (request.partition_key, request.tags[HOST_TAG], request.run_key)
        for request in tick.run_requests
    ]


def test_network_events_published__run_for_one_host__publishes_one_enriched_record_per_device(
    vendor_api: MockVendorApi,
    polled_vendor_api: PolledHostsVendorApi,
    publisher: FakeNetworkEventsPublisher,
) -> None:
    with dg.instance_for_test() as instance:
        result = _poll(instance, vendor_api, polled_vendor_api, publisher, "host_1")

    assert publisher.batches == [
        [
            {
                "schemaVersion": 1,
                "serialNumber": "SIM-1-00021",
                "host": "host_1",
                "observedAt": "2026-03-04T09:05:00Z",
                "edgeState": "CONNECTED",
                "edgeStateTime": "2026-03-04T08:00:00Z",
                "deviceStatus": "HEALTHY",
                "links": [
                    {
                        "interface": "GE1",
                        "state": "STABLE",
                        "lastActive": "2026-03-04T09:04:30Z",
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
                "runId": result.run_id,
            },
            {
                "schemaVersion": 1,
                "serialNumber": "SIM-1-00099",
                "host": "host_1",
                "observedAt": "2026-03-04T09:05:00Z",
                "edgeState": "OFFLINE",
                "edgeStateTime": "2026-03-04T07:30:00Z",
                "deviceStatus": "OUTAGE",
                "links": [],
                "inventoryMatched": False,
                "company": None,
                "runId": result.run_id,
            },
        ]
    ]


def test_network_events_published__run_for_one_host__reads_that_host_once(
    vendor_api: MockVendorApi,
    polled_vendor_api: PolledHostsVendorApi,
    publisher: FakeNetworkEventsPublisher,
) -> None:
    with (
        dg.instance_for_test() as instance,
        mock.patch.object(
            polled_vendor_api,
            "fetch_host_devices",
            wraps=polled_vendor_api.fetch_host_devices,
        ) as fetch_host_devices,
    ):
        _poll(instance, vendor_api, polled_vendor_api, publisher, "host_1")

    fetch_host_devices.assert_called_once_with(HOST_1_ENTRY)


def test_network_events_published__inventory_route_refused__the_run_still_succeeds(
    vendor_api: MockVendorApi,
    polled_vendor_api: PolledHostsVendorApi,
    publisher: FakeNetworkEventsPublisher,
) -> None:
    # `PolledHostsVendorApi.fetch_company_inventory` raises, so a run that
    # succeeds never called the inventory route: the rows came from the asset.
    with dg.instance_for_test() as instance:
        result = _poll(instance, vendor_api, polled_vendor_api, publisher, "host_1")

    assert result.success is True


def test_network_events_published__host_with_no_device__publishes_one_empty_batch(
    vendor_api: MockVendorApi,
    polled_vendor_api: PolledHostsVendorApi,
    publisher: FakeNetworkEventsPublisher,
) -> None:
    with dg.instance_for_test() as instance:
        _poll(instance, vendor_api, polled_vendor_api, publisher, "host_2")

    assert publisher.batches == [[]]


def test_network_events_published__run_for_one_host__shows_its_batch_size_as_records(
    vendor_api: MockVendorApi,
    polled_vendor_api: PolledHostsVendorApi,
    publisher: FakeNetworkEventsPublisher,
) -> None:
    # The IO manager adds a `path` of its own to the same metadata, holding
    # this run's storage directory, so the test reads only `records`.
    with dg.instance_for_test() as instance:
        result = _poll(instance, vendor_api, polled_vendor_api, publisher, "host_1")

    metadata = result.asset_materializations_for_node("network_events_published")[
        0
    ].metadata
    assert metadata["records"] == dg.IntMetadataValue(2)


def test_network_events_published__host_unreachable__fails_the_run_with_the_vendor_error(
    vendor_api: MockVendorApi,
    polled_vendor_api: PolledHostsVendorApi,
    publisher: FakeNetworkEventsPublisher,
) -> None:
    polled_vendor_api.host_devices_responses[("host_2",)] = VendorApiUnreachable(
        "http://vendor-api:8080/vendor/host_2/devices",
        "host 'host_2'",
        "connection refused",
    )

    with dg.instance_for_test() as instance:
        result = _poll(
            instance,
            vendor_api,
            polled_vendor_api,
            publisher,
            "host_2",
            raise_on_error=False,
        )

    failure = result.failure_data_for_node("network_events_published")
    assert (failure.error.cause.cls_name, failure.error.cause.message.strip()) == (
        "VendorApiUnreachable",
        "sdwan_orchestration.vendor_api.errors.VendorApiUnreachable: Could not "
        "reach the vendor API for host 'host_2' at GET "
        "http://vendor-api:8080/vendor/host_2/devices: connection refused. "
        "Check VENDOR_API_BASE and that vendor-api is running.",
    )


def test_network_events_published__partition_host_not_listed__fails_the_run_naming_the_hosts(
    vendor_api: MockVendorApi,
    polled_vendor_api: PolledHostsVendorApi,
    publisher: FakeNetworkEventsPublisher,
) -> None:
    polled_vendor_api.hosts_response = [
        host for host in polled_vendor_api.hosts_response if host["host"] != "host_3"
    ]

    with dg.instance_for_test() as instance:
        result = _poll(
            instance,
            vendor_api,
            polled_vendor_api,
            publisher,
            "host_3",
            raise_on_error=False,
        )

    failure = result.failure_data_for_node("network_events_published")
    assert failure.user_failure_data.description == (
        "The vendor API does not list host 'host_3': GET /vendor/hosts lists "
        "host_1, host_2, so this partition has no devices path to poll. Check "
        "VENDOR_API_BASE and the partition keys of HOST_RUN_LIMITS in "
        "sdwan_orchestration/network_events/jobs.py against the hosts the "
        "vendor API lists."
    )


def test_network_events_poll_schedule__no_run_in_flight__requests_one_run_per_host() -> (
    None
):
    with dg.instance_for_test() as instance:
        tick = _tick(instance)

    assert _requested(tick) == [
        ("host_1", "host_1", "2026-03-04T09:06:00+00:00/host_1"),
        ("host_2", "host_2", "2026-03-04T09:06:00+00:00/host_2"),
        ("host_3", "host_3", "2026-03-04T09:06:00+00:00/host_3"),
    ]


def test_network_events_poll_schedule__a_host_1_run_in_flight__requests_the_other_hosts_only() -> (
    None
):
    with dg.instance_for_test() as instance:
        _add_run(
            instance,
            "host_1",
            "11111111-1111-4111-8111-111111111111",
            dg.DagsterRunStatus.STARTED,
        )

        tick = _tick(instance)

    assert _requested(tick) == [
        ("host_2", "host_2", "2026-03-04T09:06:00+00:00/host_2"),
        ("host_3", "host_3", "2026-03-04T09:06:00+00:00/host_3"),
    ]


def test_network_events_poll_schedule__a_host_1_run_in_flight__logs_why_host_1_is_not_polled(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with dg.instance_for_test() as instance:
        _add_run(
            instance,
            "host_1",
            "11111111-1111-4111-8111-111111111111",
            dg.DagsterRunStatus.STARTED,
        )

        _tick(instance)

    assert _logged_messages(capsys.readouterr().err) == [
        "host_1 has 1 of its 1 allowed run(s) in flight, so this tick does not "
        "poll it."
    ]


def test_network_events_poll_schedule__one_host_3_run_in_flight__requests_a_second_one() -> (
    None
):
    with dg.instance_for_test() as instance:
        _add_run(
            instance,
            "host_3",
            "33333333-3333-4333-8333-333333333331",
            dg.DagsterRunStatus.STARTED,
        )

        tick = _tick(instance)

    assert _requested(tick) == [
        ("host_1", "host_1", "2026-03-04T09:06:00+00:00/host_1"),
        ("host_2", "host_2", "2026-03-04T09:06:00+00:00/host_2"),
        ("host_3", "host_3", "2026-03-04T09:06:00+00:00/host_3"),
    ]


def test_network_events_poll_schedule__two_host_3_runs_in_flight__requests_no_host_3_run() -> (
    None
):
    with dg.instance_for_test() as instance:
        _add_run(
            instance,
            "host_3",
            "33333333-3333-4333-8333-333333333331",
            dg.DagsterRunStatus.STARTED,
        )
        _add_run(
            instance,
            "host_3",
            "33333333-3333-4333-8333-333333333332",
            dg.DagsterRunStatus.NOT_STARTED,
        )

        tick = _tick(instance)

    assert _requested(tick) == [
        ("host_1", "host_1", "2026-03-04T09:06:00+00:00/host_1"),
        ("host_2", "host_2", "2026-03-04T09:06:00+00:00/host_2"),
    ]


def test_network_events_poll_schedule__every_host_at_its_limit__skips_the_tick_saying_why() -> (
    None
):
    with dg.instance_for_test() as instance:
        _add_run(
            instance,
            "host_1",
            "11111111-1111-4111-8111-111111111111",
            dg.DagsterRunStatus.STARTED,
        )
        _add_run(
            instance,
            "host_2",
            "22222222-2222-4222-8222-222222222221",
            dg.DagsterRunStatus.STARTING,
        )
        _add_run(
            instance,
            "host_3",
            "33333333-3333-4333-8333-333333333331",
            dg.DagsterRunStatus.STARTED,
        )
        _add_run(
            instance,
            "host_3",
            "33333333-3333-4333-8333-333333333332",
            dg.DagsterRunStatus.CANCELING,
        )

        tick = _tick(instance)

    assert (tick.run_requests, tick.skip_message) == (
        [],
        "No host polled: host_1 has 1 of its 1 allowed run(s) in flight; "
        "host_2 has 1 of its 1 allowed run(s) in flight; host_3 has 2 of its 2 "
        "allowed run(s) in flight.",
    )


def test_network_events_poll_schedule__the_last_host_1_run_failed__requests_host_1_again() -> (
    None
):
    with dg.instance_for_test() as instance:
        _add_run(
            instance,
            "host_1",
            "11111111-1111-4111-8111-111111111111",
            dg.DagsterRunStatus.FAILURE,
        )

        tick = _tick(instance)

    assert _requested(tick) == [
        ("host_1", "host_1", "2026-03-04T09:06:00+00:00/host_1"),
        ("host_2", "host_2", "2026-03-04T09:06:00+00:00/host_2"),
        ("host_3", "host_3", "2026-03-04T09:06:00+00:00/host_3"),
    ]


def test_network_events_poll_schedule__host_1_run_launched_without_host_tag__requests_the_other_hosts_only() -> (
    None
):
    # A poll materialized by hand or by a backfill carries Dagster's partition
    # tag but not `host`; it still holds its host's slot.
    with dg.instance_for_test() as instance:
        _add_run(
            instance,
            "host_1",
            "11111111-1111-4111-8111-111111111111",
            dg.DagsterRunStatus.STARTED,
            tags={PARTITION_TAG: "host_1", "dagster/backfill": "abcdefgh"},
        )

        tick = _tick(instance)

    assert _requested(tick) == [
        ("host_2", "host_2", "2026-03-04T09:06:00+00:00/host_2"),
        ("host_3", "host_3", "2026-03-04T09:06:00+00:00/host_3"),
    ]


def test_network_events_poll_schedule__another_job_running_for_host_1__requests_one_run_per_host() -> (
    None
):
    with dg.instance_for_test() as instance:
        _add_run(
            instance,
            "host_1",
            "11111111-1111-4111-8111-111111111111",
            dg.DagsterRunStatus.STARTED,
            job_name="company_inventory_refresh",
        )

        tick = _tick(instance)

    assert _requested(tick) == [
        ("host_1", "host_1", "2026-03-04T09:06:00+00:00/host_1"),
        ("host_2", "host_2", "2026-03-04T09:06:00+00:00/host_2"),
        ("host_3", "host_3", "2026-03-04T09:06:00+00:00/host_3"),
    ]


@pytest.mark.parametrize(
    "status", [dg.DagsterRunStatus.SUCCESS, dg.DagsterRunStatus.CANCELED]
)
def test_network_events_poll_schedule__the_last_host_1_run_finished__requests_host_1_again(
    status: dg.DagsterRunStatus,
) -> None:
    with dg.instance_for_test() as instance:
        _add_run(instance, "host_1", "11111111-1111-4111-8111-111111111111", status)

        tick = _tick(instance)

    assert _requested(tick) == [
        ("host_1", "host_1", "2026-03-04T09:06:00+00:00/host_1"),
        ("host_2", "host_2", "2026-03-04T09:06:00+00:00/host_2"),
        ("host_3", "host_3", "2026-03-04T09:06:00+00:00/host_3"),
    ]
