"""What the code location registers once every package is merged in.

The vendor API brings its resource, the inventory brings its asset and daily
schedule, and the network events bring their publisher resource, the polled
assets, the job one poll is and the three-minute sensor that asks for those
runs. The code location itself adds the automation condition sensor, running,
which Dagster would otherwise leave stopped.
"""

import logging

import dagster as dg
from dagster._core.definitions.asset_daemon_cursor import AssetDaemonCursor
from dagster._core.definitions.automation_tick_evaluation_context import (
    AutomationTickEvaluationContext,
)

from sdwan_orchestration.definitions import automation_condition_sensor, defs
from sdwan_orchestration.network_events.resources import NetworkEventsPublisherResource
from sdwan_orchestration.vendor_api.resource import VendorApiResource


def test_definitions__loaded__registers_the_default_resource_of_each_package() -> None:
    assert defs.resources == {
        "vendor_api": VendorApiResource(),
        "network_events_publisher": NetworkEventsPublisherResource(),
    }


def test_definitions__loaded__registers_the_inventory_and_polled_assets() -> None:
    assert sorted(
        key for asset in defs.assets for key in asset.keys
    ) == [
        dg.AssetKey(["company_inventory"]),
        dg.AssetKey(["network_events_published"]),
        dg.AssetKey(["vendor_serials_by_host"]),
    ]


def test_definitions__loaded__schedules_a_daily_inventory_run_that_is_on() -> None:
    schedule = defs.get_repository_def().get_schedule_def("company_inventory_daily")

    assert (schedule.cron_schedule, schedule.default_status) == (
        "0 0 * * *",
        dg.DefaultScheduleStatus.RUNNING,
    )


def test_definitions__scheduled_job__materializes_the_inventory_asset_without_its_checks() -> None:
    job = defs.get_repository_def().get_job("company_inventory_refresh")

    assert (
        job.asset_layer.executable_asset_keys,
        set(job.asset_layer.asset_graph.asset_check_keys),
    ) == ({dg.AssetKey(["company_inventory"])}, set())


def test_definitions__loaded__runs_the_poll_and_automation_condition_sensors() -> None:
    sensors = defs.get_repository_def().sensor_defs

    assert sorted(
        (sensor.name, sensor.minimum_interval_seconds, sensor.default_status)
        for sensor in sensors
    ) == [
        ("default_automation_condition_sensor", 30, dg.DefaultSensorStatus.RUNNING),
        ("network_events_poll_every_3_minutes", 180, dg.DefaultSensorStatus.RUNNING),
    ]


def test_definitions__poll_job__materializes_only_the_polled_assets() -> None:
    job = defs.get_repository_def().get_job("network_events_poll")

    assert (
        job.asset_layer.executable_asset_keys,
        set(job.asset_layer.asset_graph.asset_check_keys),
    ) == (
        {
            dg.AssetKey(["network_events_published"]),
            dg.AssetKey(["vendor_serials_by_host"]),
        },
        set(),
    )


def test_definitions__poll_job__is_partitioned_by_the_listed_vendor_hosts() -> None:
    job = defs.get_repository_def().get_job("network_events_poll")

    assert job.partitions_def == dg.DynamicPartitionsDefinition(name="vendor_hosts")


def test_definitions__poll_sensor__targets_the_poll_job() -> None:
    sensor = defs.get_repository_def().get_sensor_def(
        "network_events_poll_every_3_minutes"
    )

    assert sensor.job_name == "network_events_poll"


def test_definitions__automation_sensor_requests_the_missing_inventory__without_its_coverage_check() -> None:
    # A run request that names no checks gets every check on its assets, so
    # this asserts on the request the sensor's first tick makes on a fresh
    # instance. The sensor test above covers the other half: the check's
    # condition must not bring in Dagster's own, stopped, default sensor. Dagster has no public API for that request; this test uses the
    # evaluation the automation daemon runs, and may need updating with
    # Dagster.
    with dg.instance_for_test() as instance:
        run_requests, _, _ = AutomationTickEvaluationContext(
            evaluation_id=1,
            instance=instance,
            asset_graph=defs.resolve_asset_graph(),
            cursor=AssetDaemonCursor.empty(),
            materialize_run_tags={},
            observe_run_tags={},
            auto_observe_asset_keys=set(),
            asset_selection=automation_condition_sensor.asset_selection,
            logger=logging.getLogger(__name__),
            emit_backfills=False,
        ).evaluate()

    assert [
        (request.asset_selection, request.asset_check_keys)
        for request in run_requests
    ] == [([dg.AssetKey(["company_inventory"])], [])]


def test_definitions__coverage_job__runs_only_the_coverage_check() -> None:
    job = defs.resolve_job_def("company_inventory_coverage")

    assert set(job.asset_layer.asset_graph.asset_check_keys) == {
        dg.AssetCheckKey(dg.AssetKey(["company_inventory"]), "every_row_has_a_vendor_device")
    }
