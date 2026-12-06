"""What the code location registers once every package is merged in.

The vendor API brings its resource, the network events bring their publisher
resource, and the inventory brings its asset and daily schedule. The code
location itself adds the automation condition sensor, running, which Dagster
would otherwise leave stopped.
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


def test_definitions__loaded__registers_the_company_inventory_asset() -> None:
    assert [asset.key for asset in defs.assets] == [dg.AssetKey(["company_inventory"])]


def test_definitions__loaded__schedules_a_daily_run_that_is_on() -> None:
    schedules = defs.get_repository_def().schedule_defs

    assert [
        (schedule.name, schedule.cron_schedule, schedule.default_status)
        for schedule in schedules
    ] == [("company_inventory_daily", "0 0 * * *", dg.DefaultScheduleStatus.RUNNING)]


def test_definitions__scheduled_job__materializes_the_inventory_asset() -> None:
    job = defs.get_repository_def().get_job("company_inventory_refresh")

    assert job.asset_layer.executable_asset_keys == {
        dg.AssetKey(["company_inventory"])
    }


def test_definitions__loaded__runs_the_automation_condition_sensor() -> None:
    sensors = defs.get_repository_def().sensor_defs

    assert [(sensor.name, sensor.default_status) for sensor in sensors] == [
        ("default_automation_condition_sensor", dg.DefaultSensorStatus.RUNNING)
    ]
