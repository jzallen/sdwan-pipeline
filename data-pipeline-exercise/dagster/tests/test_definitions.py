"""What the code location registers once every package is merged in.

The vendor API brings its resource, the inventory brings its asset and daily
schedule, and the network events bring their publisher resource, the polled
assets, the job one poll is, the three-minute sensor that asks for those runs,
and the inventory coverage check with its own job and daily schedule. The code location itself adds the automation condition sensor, running,
which Dagster would otherwise leave stopped.
"""

import dagster as dg

from sdwan_orchestration.definitions import defs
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


def test_definitions__loaded__schedules_two_daily_runs_that_are_on() -> None:
    schedules = defs.get_repository_def().schedule_defs

    assert sorted(
        (schedule.name, schedule.cron_schedule, schedule.default_status)
        for schedule in schedules
    ) == [
        ("company_inventory_coverage_daily", "30 0 * * *", dg.DefaultScheduleStatus.RUNNING),
        ("company_inventory_daily", "0 0 * * *", dg.DefaultScheduleStatus.RUNNING),
    ]


def test_definitions__scheduled_job__materializes_the_inventory_asset_without_its_checks() -> None:
    job = defs.get_repository_def().get_job("company_inventory_refresh")

    assert (
        job.asset_layer.executable_asset_keys,
        set(job.asset_layer.asset_graph.asset_check_keys),
    ) == ({dg.AssetKey(["company_inventory"])}, set())


def test_definitions__coverage_job__runs_only_the_inventory_coverage_check() -> None:
    job = defs.get_repository_def().get_job("company_inventory_coverage")

    assert (
        job.asset_layer.executable_asset_keys,
        set(job.asset_layer.asset_graph.asset_check_keys),
    ) == (
        set(),
        {
            dg.AssetCheckKey(
                dg.AssetKey(["company_inventory"]), "every_row_has_a_vendor_device"
            )
        },
    )


def test_definitions__coverage_schedule__targets_the_coverage_job() -> None:
    schedule = defs.get_repository_def().get_schedule_def(
        "company_inventory_coverage_daily"
    )

    assert schedule.job_name == "company_inventory_coverage"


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
