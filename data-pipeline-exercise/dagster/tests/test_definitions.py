"""What the code location registers once every package is merged in.

The vendor API brings its resource; the inventory brings the asset, its check,
the daily schedule and the automation condition sensor that Dagster would
otherwise leave stopped.
"""

from __future__ import annotations

import dagster as dg

from sdwan_orchestration.definitions import defs
from sdwan_orchestration.vendor_api.resource import VendorApiResource


def test_definitions__loaded__registers_the_default_vendor_api_resource() -> None:
    assert defs.resources == {"vendor_api": VendorApiResource()}


def test_definitions__loaded__registers_the_company_inventory_asset() -> None:
    assert [asset.key for asset in defs.assets] == [dg.AssetKey(["company_inventory"])]


def test_definitions__loaded__registers_the_check_on_that_asset() -> None:
    assert [
        check_key for check in defs.asset_checks for check_key in check.check_keys
    ] == [
        dg.AssetCheckKey(
            asset_key=dg.AssetKey(["company_inventory"]),
            name="inventory_serials_on_vendor_hosts",
        )
    ]


def test_definitions__loaded__schedules_a_daily_run_that_is_on() -> None:
    schedules = defs.get_repository_def().schedule_defs

    assert [
        (schedule.name, schedule.cron_schedule, schedule.default_status)
        for schedule in schedules
    ] == [("company_inventory_daily", "0 0 * * *", dg.DefaultScheduleStatus.RUNNING)]


def test_definitions__scheduled_job__materializes_the_asset_with_its_check() -> None:
    job = defs.get_repository_def().get_job("company_inventory_refresh")

    assert job.asset_layer.executable_asset_keys == {
        dg.AssetKey(["company_inventory"])
    }
    assert list(job.asset_layer.asset_graph.asset_check_keys) == [
        dg.AssetCheckKey(
            asset_key=dg.AssetKey(["company_inventory"]),
            name="inventory_serials_on_vendor_hosts",
        )
    ]


def test_definitions__loaded__runs_the_automation_condition_sensor() -> None:
    sensors = defs.get_repository_def().sensor_defs

    assert [(sensor.name, sensor.default_status) for sensor in sensors] == [
        ("default_automation_condition_sensor", dg.DefaultSensorStatus.RUNNING)
    ]
