"""The decisions the poll sensor, the poll check and a poll run make.

Each sensor test builds a sensor context on a throwaway instance, calls the
sensor and compares the whole `SensorResult` it returns. `evaluate_tick` is not
used: it resolves run requests against partitions that only exist once the
daemon has applied the same tick's `AddDynamicPartitionsRequest`, so it can't
evaluate a first tick. The sensor reads the clock through `jobs._now`, which
every test here replaces, so a tick's `poll_tick` tag is a fixed value instead
of the second the test ran in.

What a poll run does inside Dagster is run in process by `dg.materialize` on a
throwaway instance: the stub `vendor_api` answers for the run's host, a stub IO
manager stands for the stored `company_inventory` the run loads, and a stub
publisher keeps the batch it drew. That shows the check evaluation landing on
the run's host partition and the inventory reaching the records. The real
vendor and Kafka adapters stay out of it; `test_enrichment.py`,
`test_publisher.py` and `tests/vendor_api/` cover the code they call.
"""

from datetime import datetime, timedelta, timezone

import dagster as dg
import pytest

from sdwan_orchestration.network_events.jobs import (
    PolledHost,
    network_events_poll_sensor,
    network_events_published,
    poll_duration_check,
    tick_tag_value,
)
from sdwan_orchestration.vendor_api.schemas import InventoryIndex, VendorHost

TICK_MOMENT = datetime(2026, 12, 7, 5, 4, 27, 123456, tzinfo=timezone.utc)
"""The instant every tick in this module reads from the clock."""

TICK = "2026-12-07T05:04:27+00:00"
"""`TICK_MOMENT` as the `poll_tick` tag spells it."""

HOST_1: VendorHost = {
    "host": "host_1",
    "devicesPath": "/vendor/host_1/devices",
    "deviceCount": 100,
    "delayMinutes": 1,
}
HOST_2: VendorHost = {
    "host": "host_2",
    "devicesPath": "/vendor/host_2/devices",
    "deviceCount": 200,
    "delayMinutes": 2,
}
HOST_3: VendorHost = {
    "host": "host_3",
    "devicesPath": "/vendor/host_3/devices",
    "deviceCount": 1000,
    "delayMinutes": 3,
}


class StubVendorApi:
    """`list_hosts`, the only vendor call the sensor makes, counting its calls."""

    def __init__(self, hosts: list[VendorHost]) -> None:
        self.hosts = hosts
        self.list_hosts_calls = 0

    def list_hosts(self) -> list[VendorHost]:
        self.list_hosts_calls += 1
        return self.hosts


class StubPublisher:
    """`NetworkEventsPublisherResource.publish`, keeping each batch it drew."""

    def __init__(self) -> None:
        self.batches: list[list[dict]] = []

    def publish(self, records) -> None:
        self.batches.append(list(records))


class StoredInventory(dg.IOManager):
    """The IO manager a poll run loads the stored `company_inventory` through.

    A poll run stores no value of its own -- its asset function returns a
    `MaterializeResult` -- so a write here is a defect, not a case to stub.
    """

    def __init__(self, index: InventoryIndex) -> None:
        self._index = index

    def load_input(self, context: dg.InputContext) -> InventoryIndex:
        return self._index

    def handle_output(self, context: dg.OutputContext, obj: object) -> None:
        raise AssertionError("a poll run stores no value through the IO manager")


@pytest.fixture
def instance():
    with dg.instance_for_test() as instance:
        yield instance


@pytest.fixture(autouse=True)
def fixed_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every tick reads `TICK_MOMENT`, so its tag value is `TICK`."""
    monkeypatch.setattr(
        "sdwan_orchestration.network_events.jobs._now", lambda: TICK_MOMENT
    )


@pytest.fixture
def stocked_instance(instance: dg.DagsterInstance) -> dg.DagsterInstance:
    """An instance where `company_inventory` has been stored once."""
    instance.report_runless_asset_event(dg.AssetMaterialization("company_inventory"))
    return instance


def _tick(instance: dg.DagsterInstance, vendor_api: StubVendorApi) -> dg.SensorResult:
    return network_events_poll_sensor(
        dg.build_sensor_context(instance=instance, resources={"vendor_api": vendor_api})
    )


def _poll_request(entry: VendorHost) -> dg.RunRequest:
    return dg.RunRequest(
        partition_key=entry["host"],
        tags={"host": entry["host"], "poll_tick": TICK},
        run_config=dg.RunConfig(ops={"network_events_published": _polled_host(entry)}),
    )


def _polled_host(entry: VendorHost) -> PolledHost:
    return PolledHost(
        host=entry["host"],
        devices_path=entry["devicesPath"],
        device_count=entry["deviceCount"],
        delay_minutes=entry["delayMinutes"],
    )


def _poll_run(
    instance: dg.DagsterInstance,
    vendor_api,
    publisher: StubPublisher,
    entry: VendorHost,
) -> dg.ExecuteInProcessResult:
    """Run one poll of `entry`'s host in process, as its partition's run.

    `company_inventory` is an external asset here: the run loads it through the
    IO manager, as it does in the stack, instead of materializing it first.
    """
    instance.add_dynamic_partitions("vendor_hosts", [entry["host"]])
    inventory: InventoryIndex = {
        row["serialNumber"]: row
        for row in vendor_api.company_inventory_response["devices"]
    }
    return dg.materialize(
        [network_events_published, dg.AssetSpec("company_inventory")],
        partition_key=entry["host"],
        instance=instance,
        resources={
            "vendor_api": vendor_api,
            "network_events_publisher": publisher,
            "io_manager": StoredInventory(inventory),
        },
        run_config=dg.RunConfig(ops={"network_events_published": _polled_host(entry)}),
    )


def _add_poll_run(
    instance: dg.DagsterInstance,
    run_id: str,
    status: dg.DagsterRunStatus,
    tags: dict[str, str],
    job_name: str = "network_events_poll",
) -> None:
    instance.add_run(
        dg.DagsterRun(job_name=job_name, run_id=run_id, status=status, tags=tags)
    )


def test_network_events_poll_sensor__inventory_never_stored__skips_without_listing_hosts(
    instance: dg.DagsterInstance,
) -> None:
    vendor_api = StubVendorApi([HOST_1, HOST_2, HOST_3])

    result = _tick(instance, vendor_api)

    assert (result, vendor_api.list_hosts_calls) == (
        dg.SensorResult(
            skip_reason="company_inventory has not been materialized yet, so a "
            "poll run would have no inventory to load."
        ),
        0,
    )


def test_network_events_poll_sensor__first_tick__adds_every_listed_host_and_polls_each(
    stocked_instance: dg.DagsterInstance,
) -> None:
    result = _tick(stocked_instance, StubVendorApi([HOST_1, HOST_2, HOST_3]))

    assert result == dg.SensorResult(
        run_requests=[_poll_request(HOST_1), _poll_request(HOST_2), _poll_request(HOST_3)],
        dynamic_partitions_requests=[
            dg.AddDynamicPartitionsRequest("vendor_hosts", ["host_1", "host_2", "host_3"])
        ],
    )


def test_network_events_poll_sensor__a_tick__lists_the_hosts_once(
    stocked_instance: dg.DagsterInstance,
) -> None:
    vendor_api = StubVendorApi([HOST_1, HOST_2, HOST_3])

    _tick(stocked_instance, vendor_api)

    assert vendor_api.list_hosts_calls == 1


def test_network_events_poll_sensor__a_newly_listed_host__adds_only_that_host(
    stocked_instance: dg.DagsterInstance,
) -> None:
    stocked_instance.add_dynamic_partitions("vendor_hosts", ["host_1", "host_2"])

    result = _tick(stocked_instance, StubVendorApi([HOST_1, HOST_2, HOST_3]))

    assert result == dg.SensorResult(
        run_requests=[_poll_request(HOST_1), _poll_request(HOST_2), _poll_request(HOST_3)],
        dynamic_partitions_requests=[
            dg.AddDynamicPartitionsRequest("vendor_hosts", ["host_3"])
        ],
    )


def test_network_events_poll_sensor__a_host_no_longer_listed__is_not_polled(
    stocked_instance: dg.DagsterInstance,
) -> None:
    stocked_instance.add_dynamic_partitions("vendor_hosts", ["host_1", "host_2", "host_3"])

    result = _tick(stocked_instance, StubVendorApi([HOST_1, HOST_3]))

    assert result == dg.SensorResult(
        run_requests=[_poll_request(HOST_1), _poll_request(HOST_3)],
        dynamic_partitions_requests=[],
    )


def test_network_events_poll_sensor__earlier_runs_in_flight__still_polls_every_host(
    stocked_instance: dg.DagsterInstance,
) -> None:
    stocked_instance.add_dynamic_partitions("vendor_hosts", ["host_1", "host_2", "host_3"])
    for run_id in [
        "33333333-3333-4333-8333-333333333331",
        "33333333-3333-4333-8333-333333333332",
    ]:
        _add_poll_run(
            stocked_instance,
            run_id,
            dg.DagsterRunStatus.STARTED,
            {"dagster/partition": "host_3", "host": "host_3"},
        )

    result = _tick(stocked_instance, StubVendorApi([HOST_1, HOST_2, HOST_3]))

    assert result == dg.SensorResult(
        run_requests=[_poll_request(HOST_1), _poll_request(HOST_2), _poll_request(HOST_3)],
        dynamic_partitions_requests=[],
    )


def test_network_events_poll_sensor__earlier_runs_in_flight__logs_each_overlapping_host(
    stocked_instance: dg.DagsterInstance, capsys: pytest.CaptureFixture[str]
) -> None:
    # host_1's run came from a backfill, so it has Dagster's partition tag but
    # no `host` tag. host_2's run is finished, and the other job's run is not a
    # poll, so neither is logged.
    _add_poll_run(
        stocked_instance,
        "11111111-1111-4111-8111-111111111111",
        dg.DagsterRunStatus.STARTED,
        {"dagster/partition": "host_1", "dagster/backfill": "abcdefgh"},
    )
    _add_poll_run(
        stocked_instance,
        "22222222-2222-4222-8222-222222222221",
        dg.DagsterRunStatus.FAILURE,
        {"dagster/partition": "host_2", "host": "host_2"},
    )
    _add_poll_run(
        stocked_instance,
        "33333333-3333-4333-8333-333333333331",
        dg.DagsterRunStatus.STARTED,
        {"dagster/partition": "host_3", "host": "host_3"},
    )
    _add_poll_run(
        stocked_instance,
        "44444444-4444-4444-8444-444444444441",
        dg.DagsterRunStatus.STARTED,
        {"dagster/partition": "host_3"},
        job_name="company_inventory_refresh",
    )

    _tick(stocked_instance, StubVendorApi([HOST_1, HOST_2, HOST_3]))

    # Dagster's tick logger writes to stderr only, so pytest's caplog never
    # sees it; the INFO lines are read from there, without their prefix.
    assert [
        line.split(" - dagster - INFO - ", 1)[1]
        for line in capsys.readouterr().err.splitlines()
        if " - dagster - INFO - " in line
    ] == [
        "host_1 still has 1 earlier run(s) in flight; polling it again.",
        "host_3 still has 1 earlier run(s) in flight; polling it again.",
    ]


def test_network_events_poll_sensor__a_tick__tags_every_run_with_that_one_tick(
    stocked_instance: dg.DagsterInstance, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A clock that moves a second per call, so a tag value per host would show
    # up as three values instead of the tick's one.
    moments = iter(TICK_MOMENT + timedelta(seconds=n) for n in range(10))
    monkeypatch.setattr(
        "sdwan_orchestration.network_events.jobs._now", lambda: next(moments)
    )

    result = _tick(stocked_instance, StubVendorApi([HOST_1, HOST_2, HOST_3]))

    assert {request.tags["poll_tick"] for request in result.run_requests} == {TICK}


def test_network_events_poll_sensor__no_host_listed__skips_the_tick_saying_so(
    stocked_instance: dg.DagsterInstance,
) -> None:
    assert _tick(stocked_instance, StubVendorApi([])) == dg.SensorResult(
        skip_reason="GET /vendor/hosts listed no host."
    )


def test_poll_duration_check__within_three_minutes__passes() -> None:
    assert poll_duration_check("host_1", 180.0) == dg.AssetCheckResult(
        check_name="polled_within_three_minutes",
        passed=True,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={"poll_seconds": 180.0},
        description="host_1 took 180 s, within the 180 s between ticks.",
    )


def test_poll_duration_check__over_three_minutes__fails_as_a_warning() -> None:
    assert poll_duration_check("host_3", 207.4) == dg.AssetCheckResult(
        check_name="polled_within_three_minutes",
        passed=False,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={"poll_seconds": 207.4},
        description="host_3 took 207.4 s, over the 180 s between ticks.",
    )


def test_tick_tag_value__microseconds__are_dropped_for_the_second() -> None:
    assert tick_tag_value(TICK_MOMENT) == "2026-12-07T05:04:27+00:00"


def test_tick_tag_value__an_instant_in_another_zone__reads_it_in_utc() -> None:
    assert (
        tick_tag_value(TICK_MOMENT.astimezone(timezone(timedelta(hours=-5))))
        == "2026-12-07T05:04:27+00:00"
    )


def test_network_events_published__a_poll_run__checks_the_duration_of_its_host(
    instance: dg.DagsterInstance, vendor_api
) -> None:
    # The mock's snapshot, read as host_3's, so the device it reports still
    # matches the inventory row the stored inventory holds.
    vendor_api.host_devices_responses[("host_3",)] = {
        **vendor_api.host_devices_responses[("host_1",)],
        "host": "host_3",
    }

    result = _poll_run(instance, vendor_api, StubPublisher(), HOST_3)

    assert [
        (evaluation.check_name, evaluation.partition, evaluation.passed)
        for evaluation in result.get_asset_check_evaluations()
    ] == [("polled_within_three_minutes", "host_3", True)]


def test_network_events_published__a_poll_run__publishes_its_hosts_enriched_records(
    instance: dg.DagsterInstance, vendor_api
) -> None:
    vendor_api.host_devices_responses[("host_3",)] = {
        **vendor_api.host_devices_responses[("host_1",)],
        "host": "host_3",
    }
    publisher = StubPublisher()

    _poll_run(instance, vendor_api, publisher, HOST_3)

    assert [
        [
            (record["serialNumber"], record["host"], record["company"]["companyName"])
            for record in batch
        ]
        for batch in publisher.batches
    ] == [[("SIM-1-00021", "host_3", "Contoso Logistics")]]
