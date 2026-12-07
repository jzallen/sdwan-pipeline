"""What one poll run publishes, and which runs a sensor tick asks for.

The run tests execute the real job against `dg.instance_for_test()`, so the
inventory the asset reads travels through the IO manager exactly as it does in
the deployment: the `company_inventory` asset is materialized first, and the
poll run loads what it stored. A run gets its host entry from its config, so
`RunVendorApi` refuses both `GET /vendor/hosts` and `GET /company/inventory`:
a run that calls either fails the test that exercises it.

The sensor tests call the sensor function and assert the `SensorResult` it
returns. `evaluate_tick` would resolve each run request against partitions
that only exist once the daemon has applied the tick's own
`AddDynamicPartitionsRequest`, so it can't evaluate a first tick. A tick only
ever counts run records, so a stored run with a status and Dagster's partition
tag is the whole input the sensor reads besides the host list; a run the
sensor started also carries `host`, which `_add_run` copies. The statuses
seeded are the ones a `dg.DagsterRun` takes without a remote job origin, which
`QUEUED` requires; the tick passes `RUNS_IN_FLIGHT` to one filter, so a status
it holds is counted or none is.
"""

from unittest import mock

import dagster as dg
import pytest

from sdwan_orchestration.inventory.assets import company_inventory
from sdwan_orchestration.network_events.jobs import (
    HOST_TAG,
    PARTITION_TAG,
    POLL_JOB_NAME,
    VENDOR_HOSTS,
    PolledHost,
    network_events_poll_job,
    network_events_poll_sensor,
    network_events_published,
)
from sdwan_orchestration.network_events.publisher import RecordBatch
from sdwan_orchestration.network_events.schemas import NetworkEventRecord
from sdwan_orchestration.vendor_api.errors import VendorApiUnreachable
from sdwan_orchestration.vendor_api.schemas import VendorDevicesResponse, VendorHost
from tests.conftest import MockVendorApi

_CONSOLE_INFO_PREFIX = " - dagster - INFO - "
"""What Dagster's console handler writes before an INFO message of a tick."""

HOST_1_ENTRY: VendorHost = {
    "host": "host_1",
    "devicesPath": "/vendor/host_1/devices",
    "deviceCount": 2,
    "delayMinutes": 1,
}

HOST_2_ENTRY: VendorHost = {
    "host": "host_2",
    "devicesPath": "/vendor/host_2/devices",
    "deviceCount": 0,
    "delayMinutes": 2,
}

HOST_3_ENTRY: VendorHost = {
    "host": "host_3",
    "devicesPath": "/vendor/host_3/devices",
    "deviceCount": 0,
    "delayMinutes": 3,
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


class ListedHostsVendorApi(MockVendorApi):
    """The vendor API a sensor tick reads: three hosts listed."""

    def __init__(self) -> None:
        super().__init__()
        self.hosts_response = [HOST_1_ENTRY, HOST_2_ENTRY, HOST_3_ENTRY]


class RunVendorApi(MockVendorApi):
    """The vendor API a poll run may call: devices only.

    `list_hosts` and `fetch_company_inventory` raise, because a run takes its
    host from its config and its inventory from the stored asset. `host_1`
    answers with two devices and `host_2` with none.
    """

    def __init__(self) -> None:
        super().__init__()
        self.host_devices_responses = {
            ("host_1",): HOST_1_DEVICES,
            ("host_2",): {
                "host": "host_2",
                "observedAt": "2026-03-04T09:05:00Z",
                "edges": [],
            },
        }

    def list_hosts(self) -> list[VendorHost]:
        raise AssertionError(
            "a poll run must use the host entry in its config, never "
            "GET /vendor/hosts"
        )

    def fetch_company_inventory(self) -> None:
        raise AssertionError(
            "a poll run must read the stored company_inventory asset, never "
            "GET /company/inventory"
        )


@pytest.fixture
def listed_vendor_api() -> ListedHostsVendorApi:
    return ListedHostsVendorApi()


@pytest.fixture
def run_vendor_api() -> RunVendorApi:
    return RunVendorApi()


@pytest.fixture
def publisher() -> FakeNetworkEventsPublisher:
    return FakeNetworkEventsPublisher()


@pytest.fixture
def instance():
    with dg.instance_for_test() as instance:
        yield instance


@pytest.fixture
def stocked_instance(instance: dg.DagsterInstance) -> dg.DagsterInstance:
    """An instance where `company_inventory` has been stored once."""
    instance.report_runless_asset_event(dg.AssetMaterialization("company_inventory"))
    return instance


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


def _poll(
    instance: dg.DagsterInstance,
    inventory_vendor_api: MockVendorApi,
    run_vendor_api: RunVendorApi,
    publisher: FakeNetworkEventsPublisher,
    entry: VendorHost,
    raise_on_error: bool = True,
) -> dg.ExecuteInProcessResult:
    """Cache the inventory on this instance, then run one poll of `entry`."""
    dg.materialize(
        [company_inventory],
        resources={"vendor_api": inventory_vendor_api},
        instance=instance,
    )
    instance.add_dynamic_partitions(VENDOR_HOSTS.name, [entry["host"]])
    return (
        dg.Definitions(
            assets=[company_inventory, network_events_published],
            jobs=[network_events_poll_job],
            resources={
                "vendor_api": run_vendor_api,
                "network_events_publisher": publisher,
            },
        )
        .resolve_job_def(POLL_JOB_NAME)
        .execute_in_process(
            partition_key=entry["host"],
            run_config=dg.RunConfig(
                ops={"network_events_published": PolledHost.from_vendor_host(entry)}
            ),
            instance=instance,
            raise_on_error=raise_on_error,
        )
    )


def _tick(
    instance: dg.DagsterInstance, vendor_api: ListedHostsVendorApi
) -> dg.SensorResult:
    """Evaluate one tick of the poll sensor against this instance's runs."""
    return network_events_poll_sensor(
        dg.build_sensor_context(instance=instance, resources={"vendor_api": vendor_api})
    )


def _poll_request(entry: VendorHost) -> dg.RunRequest:
    """The run request a tick makes for `entry`, written out field by field."""
    return dg.RunRequest(
        partition_key=entry["host"],
        tags={"host": entry["host"]},
        run_config=dg.RunConfig(
            ops={
                "network_events_published": PolledHost(
                    host=entry["host"],
                    devices_path=entry["devicesPath"],
                    device_count=entry["deviceCount"],
                    delay_minutes=entry["delayMinutes"],
                )
            }
        ),
    )


def _add_run(
    instance: dg.DagsterInstance,
    host: str,
    run_id: str,
    status: dg.DagsterRunStatus,
    job_name: str = POLL_JOB_NAME,
    tags: dict[str, str] | None = None,
) -> None:
    """A stored run of `host` in `status`, tagged as a sensor's poll by default."""
    instance.add_run(
        dg.DagsterRun(
            job_name=job_name,
            run_id=run_id,
            status=status,
            tags={PARTITION_TAG: host, HOST_TAG: host} if tags is None else tags,
        )
    )


def test_network_events_published__run_for_one_host__publishes_one_enriched_record_per_device(
    instance: dg.DagsterInstance,
    vendor_api: MockVendorApi,
    run_vendor_api: RunVendorApi,
    publisher: FakeNetworkEventsPublisher,
) -> None:
    result = _poll(instance, vendor_api, run_vendor_api, publisher, HOST_1_ENTRY)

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


def test_network_events_published__run_for_one_host__reads_the_configured_host_once(
    instance: dg.DagsterInstance,
    vendor_api: MockVendorApi,
    run_vendor_api: RunVendorApi,
    publisher: FakeNetworkEventsPublisher,
) -> None:
    with mock.patch.object(
        run_vendor_api,
        "fetch_host_devices",
        wraps=run_vendor_api.fetch_host_devices,
    ) as fetch_host_devices:
        _poll(instance, vendor_api, run_vendor_api, publisher, HOST_1_ENTRY)

    fetch_host_devices.assert_called_once_with(
        {
            "host": "host_1",
            "devicesPath": "/vendor/host_1/devices",
            "deviceCount": 2,
            "delayMinutes": 1,
        }
    )


def test_network_events_published__host_and_inventory_routes_refused__the_run_still_succeeds(
    instance: dg.DagsterInstance,
    vendor_api: MockVendorApi,
    run_vendor_api: RunVendorApi,
    publisher: FakeNetworkEventsPublisher,
) -> None:
    # `RunVendorApi` raises on `list_hosts` and `fetch_company_inventory`, so a
    # run that succeeds took its host from its config and its rows from the
    # stored asset.
    result = _poll(instance, vendor_api, run_vendor_api, publisher, HOST_1_ENTRY)

    assert result.success is True


def test_network_events_published__host_with_no_device__publishes_one_empty_batch(
    instance: dg.DagsterInstance,
    vendor_api: MockVendorApi,
    run_vendor_api: RunVendorApi,
    publisher: FakeNetworkEventsPublisher,
) -> None:
    _poll(instance, vendor_api, run_vendor_api, publisher, HOST_2_ENTRY)

    assert publisher.batches == [[]]


def test_network_events_published__run_for_one_host__shows_its_batch_size_as_records(
    instance: dg.DagsterInstance,
    vendor_api: MockVendorApi,
    run_vendor_api: RunVendorApi,
    publisher: FakeNetworkEventsPublisher,
) -> None:
    # The IO manager adds a `path` of its own to the same metadata, holding
    # this run's storage directory, so the test reads only `records`.
    result = _poll(instance, vendor_api, run_vendor_api, publisher, HOST_1_ENTRY)

    metadata = result.asset_materializations_for_node("network_events_published")[
        0
    ].metadata
    assert metadata["records"] == dg.IntMetadataValue(2)


def test_network_events_published__host_unreachable__fails_the_run_with_the_vendor_error(
    instance: dg.DagsterInstance,
    vendor_api: MockVendorApi,
    run_vendor_api: RunVendorApi,
    publisher: FakeNetworkEventsPublisher,
) -> None:
    run_vendor_api.host_devices_responses[("host_3",)] = VendorApiUnreachable(
        "http://vendor-api:8080/vendor/host_3/devices",
        "host 'host_3'",
        "connection refused",
    )

    result = _poll(
        instance, vendor_api, run_vendor_api, publisher, HOST_3_ENTRY, raise_on_error=False
    )

    failure = result.failure_data_for_node("network_events_published")
    assert (failure.error.cause.cls_name, failure.error.cause.message.strip()) == (
        "VendorApiUnreachable",
        "sdwan_orchestration.vendor_api.errors.VendorApiUnreachable: Could not "
        "reach the vendor API for host 'host_3' at GET "
        "http://vendor-api:8080/vendor/host_3/devices: connection refused. "
        "Check VENDOR_API_BASE and that vendor-api is running.",
    )


def test_network_events_poll_sensor__inventory_never_stored__skips_without_listing_hosts(
    instance: dg.DagsterInstance, listed_vendor_api: ListedHostsVendorApi
) -> None:
    with mock.patch.object(listed_vendor_api, "list_hosts") as list_hosts:
        result = _tick(instance, listed_vendor_api)

    assert (result, list_hosts.call_count) == (
        dg.SensorResult(
            skip_reason="company_inventory has not been materialized yet, so a "
            "poll run would have no inventory to load."
        ),
        0,
    )


def test_network_events_poll_sensor__first_tick__adds_every_listed_host_and_polls_each(
    stocked_instance: dg.DagsterInstance, listed_vendor_api: ListedHostsVendorApi
) -> None:
    assert _tick(stocked_instance, listed_vendor_api) == dg.SensorResult(
        run_requests=[
            _poll_request(HOST_1_ENTRY),
            _poll_request(HOST_2_ENTRY),
            _poll_request(HOST_3_ENTRY),
        ],
        dynamic_partitions_requests=[
            dg.AddDynamicPartitionsRequest("vendor_hosts", ["host_1", "host_2", "host_3"])
        ],
    )


def test_network_events_poll_sensor__a_tick__lists_the_hosts_once(
    stocked_instance: dg.DagsterInstance, listed_vendor_api: ListedHostsVendorApi
) -> None:
    with mock.patch.object(
        listed_vendor_api, "list_hosts", wraps=listed_vendor_api.list_hosts
    ) as list_hosts:
        _tick(stocked_instance, listed_vendor_api)

    list_hosts.assert_called_once_with()


def test_network_events_poll_sensor__a_newly_listed_host__adds_only_that_host(
    stocked_instance: dg.DagsterInstance, listed_vendor_api: ListedHostsVendorApi
) -> None:
    stocked_instance.add_dynamic_partitions("vendor_hosts", ["host_1", "host_2", "host_3"])
    host_4: VendorHost = {
        "host": "host_4",
        "devicesPath": "/vendor/host_4/devices",
        "deviceCount": 50,
        "delayMinutes": 1,
    }
    listed_vendor_api.hosts_response = [*listed_vendor_api.hosts_response, host_4]

    assert _tick(stocked_instance, listed_vendor_api) == dg.SensorResult(
        run_requests=[
            _poll_request(HOST_1_ENTRY),
            _poll_request(HOST_2_ENTRY),
            _poll_request(HOST_3_ENTRY),
            _poll_request(host_4),
        ],
        dynamic_partitions_requests=[
            dg.AddDynamicPartitionsRequest("vendor_hosts", ["host_4"])
        ],
    )


def test_network_events_poll_sensor__a_host_no_longer_listed__is_not_polled(
    stocked_instance: dg.DagsterInstance, listed_vendor_api: ListedHostsVendorApi
) -> None:
    stocked_instance.add_dynamic_partitions("vendor_hosts", ["host_1", "host_2", "host_3"])
    listed_vendor_api.hosts_response = [HOST_1_ENTRY, HOST_3_ENTRY]

    assert _tick(stocked_instance, listed_vendor_api) == dg.SensorResult(
        run_requests=[_poll_request(HOST_1_ENTRY), _poll_request(HOST_3_ENTRY)],
        dynamic_partitions_requests=[],
    )


def test_network_events_poll_sensor__one_host_1_run_in_flight__requests_a_second_one(
    stocked_instance: dg.DagsterInstance, listed_vendor_api: ListedHostsVendorApi
) -> None:
    stocked_instance.add_dynamic_partitions("vendor_hosts", ["host_1", "host_2", "host_3"])
    _add_run(
        stocked_instance,
        "host_1",
        "11111111-1111-4111-8111-111111111111",
        dg.DagsterRunStatus.STARTED,
    )

    assert _tick(stocked_instance, listed_vendor_api).run_requests == [
        _poll_request(HOST_1_ENTRY),
        _poll_request(HOST_2_ENTRY),
        _poll_request(HOST_3_ENTRY),
    ]


def test_network_events_poll_sensor__two_host_1_runs_in_flight__requests_the_other_hosts_only(
    stocked_instance: dg.DagsterInstance, listed_vendor_api: ListedHostsVendorApi
) -> None:
    stocked_instance.add_dynamic_partitions("vendor_hosts", ["host_1", "host_2", "host_3"])
    _add_run(
        stocked_instance,
        "host_1",
        "11111111-1111-4111-8111-111111111111",
        dg.DagsterRunStatus.STARTED,
    )
    _add_run(
        stocked_instance,
        "host_1",
        "11111111-1111-4111-8111-111111111112",
        dg.DagsterRunStatus.NOT_STARTED,
    )

    assert _tick(stocked_instance, listed_vendor_api).run_requests == [
        _poll_request(HOST_2_ENTRY),
        _poll_request(HOST_3_ENTRY),
    ]


def test_network_events_poll_sensor__two_host_1_runs_in_flight__logs_why_host_1_is_not_polled(
    stocked_instance: dg.DagsterInstance,
    listed_vendor_api: ListedHostsVendorApi,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _add_run(
        stocked_instance,
        "host_1",
        "11111111-1111-4111-8111-111111111111",
        dg.DagsterRunStatus.STARTED,
    )
    _add_run(
        stocked_instance,
        "host_1",
        "11111111-1111-4111-8111-111111111112",
        dg.DagsterRunStatus.STARTED,
    )

    _tick(stocked_instance, listed_vendor_api)

    assert _logged_messages(capsys.readouterr().err) == [
        "host_1 has 2 of its 2 allowed runs in flight, so this tick does not "
        "poll it."
    ]


def test_network_events_poll_sensor__every_host_at_its_limit__skips_the_tick_saying_why(
    stocked_instance: dg.DagsterInstance, listed_vendor_api: ListedHostsVendorApi
) -> None:
    stocked_instance.add_dynamic_partitions("vendor_hosts", ["host_1", "host_2", "host_3"])
    for host, run_id, status in [
        ("host_1", "11111111-1111-4111-8111-111111111111", dg.DagsterRunStatus.STARTED),
        ("host_1", "11111111-1111-4111-8111-111111111112", dg.DagsterRunStatus.STARTING),
        ("host_2", "22222222-2222-4222-8222-222222222221", dg.DagsterRunStatus.STARTED),
        ("host_2", "22222222-2222-4222-8222-222222222222", dg.DagsterRunStatus.CANCELING),
        ("host_3", "33333333-3333-4333-8333-333333333331", dg.DagsterRunStatus.STARTED),
        ("host_3", "33333333-3333-4333-8333-333333333332", dg.DagsterRunStatus.NOT_STARTED),
    ]:
        _add_run(stocked_instance, host, run_id, status)

    assert _tick(stocked_instance, listed_vendor_api) == dg.SensorResult(
        skip_reason="No host polled: host_1 has 2 of its 2 allowed runs in flight; "
        "host_2 has 2 of its 2 allowed runs in flight; host_3 has 2 of its 2 "
        "allowed runs in flight.",
        dynamic_partitions_requests=[],
    )


def test_network_events_poll_sensor__no_host_listed__skips_the_tick_saying_so(
    stocked_instance: dg.DagsterInstance, listed_vendor_api: ListedHostsVendorApi
) -> None:
    listed_vendor_api.hosts_response = []

    assert _tick(stocked_instance, listed_vendor_api) == dg.SensorResult(
        skip_reason="No host polled: no host listed.", dynamic_partitions_requests=[]
    )


def test_network_events_poll_sensor__host_1_runs_launched_without_host_tag__still_count(
    stocked_instance: dg.DagsterInstance, listed_vendor_api: ListedHostsVendorApi
) -> None:
    # A poll materialized by hand or by a backfill carries Dagster's partition
    # tag but not `host`; it still holds one of its host's slots.
    stocked_instance.add_dynamic_partitions("vendor_hosts", ["host_1", "host_2", "host_3"])
    for run_id in [
        "11111111-1111-4111-8111-111111111111",
        "11111111-1111-4111-8111-111111111112",
    ]:
        _add_run(
            stocked_instance,
            "host_1",
            run_id,
            dg.DagsterRunStatus.STARTED,
            tags={PARTITION_TAG: "host_1", "dagster/backfill": "abcdefgh"},
        )

    assert _tick(stocked_instance, listed_vendor_api).run_requests == [
        _poll_request(HOST_2_ENTRY),
        _poll_request(HOST_3_ENTRY),
    ]


def test_network_events_poll_sensor__other_jobs_running_for_host_1__requests_one_run_per_host(
    stocked_instance: dg.DagsterInstance, listed_vendor_api: ListedHostsVendorApi
) -> None:
    stocked_instance.add_dynamic_partitions("vendor_hosts", ["host_1", "host_2", "host_3"])
    for run_id in [
        "11111111-1111-4111-8111-111111111111",
        "11111111-1111-4111-8111-111111111112",
    ]:
        _add_run(
            stocked_instance,
            "host_1",
            run_id,
            dg.DagsterRunStatus.STARTED,
            job_name="company_inventory_refresh",
        )

    assert _tick(stocked_instance, listed_vendor_api).run_requests == [
        _poll_request(HOST_1_ENTRY),
        _poll_request(HOST_2_ENTRY),
        _poll_request(HOST_3_ENTRY),
    ]


@pytest.mark.parametrize(
    "status",
    [
        dg.DagsterRunStatus.FAILURE,
        dg.DagsterRunStatus.SUCCESS,
        dg.DagsterRunStatus.CANCELED,
    ],
)
def test_network_events_poll_sensor__the_last_host_1_runs_finished__requests_host_1_again(
    stocked_instance: dg.DagsterInstance,
    listed_vendor_api: ListedHostsVendorApi,
    status: dg.DagsterRunStatus,
) -> None:
    stocked_instance.add_dynamic_partitions("vendor_hosts", ["host_1", "host_2", "host_3"])
    for run_id in [
        "11111111-1111-4111-8111-111111111111",
        "11111111-1111-4111-8111-111111111112",
    ]:
        _add_run(stocked_instance, "host_1", run_id, status)

    assert _tick(stocked_instance, listed_vendor_api).run_requests == [
        _poll_request(HOST_1_ENTRY),
        _poll_request(HOST_2_ENTRY),
        _poll_request(HOST_3_ENTRY),
    ]
