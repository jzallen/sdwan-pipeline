"""What the inventory asset stores and when it refreshes.

The `vendor_api` fixture (tests/conftest.py) never reaches HTTP and succeeds by
default.
"""

from __future__ import annotations

from unittest import mock

import dagster as dg

from sdwan_orchestration.inventory.assets import (
    company_inventory,
    company_inventory_daily_schedule,
)

_COMPANY_ONLY_ROW = {
    "serialNumber": "COMPANY-ONLY-001",
    "edgeId": 0,
    "companyId": "C-FABRIKAM",
    "companyName": "Fabrikam Retail",
    "siteId": "SITE-9007",
    "siteName": "Lisbon site 9007",
    "city": "Lisbon",
    "region": "Lisboa",
    "utcOffsetHours": 0,
    "managementStatus": "Pending install",
    "serviceTier": "Bronze",
    "links": [],
}
"""An inventory row no vendor host reports; the real inventory has five."""

def test_company_inventory__materialized__calls_the_inventory_route_once(
    vendor_api,
) -> None:
    with mock.patch.object(
        vendor_api,
        "fetch_company_inventory",
        wraps=vendor_api.fetch_company_inventory,
    ) as fetch_company_inventory:
        dg.materialize([company_inventory], resources={"vendor_api": vendor_api})

    fetch_company_inventory.assert_called_once_with()


def test_company_inventory__materialized__stores_each_row_unchanged_under_its_serial(
    vendor_api,
) -> None:
    [row] = vendor_api.company_inventory_response["devices"]
    vendor_api.company_inventory_response["devices"].append(_COMPANY_ONLY_ROW)

    result = dg.materialize([company_inventory], resources={"vendor_api": vendor_api})

    assert result.output_for_node("company_inventory") == {
        "SIM-1-00021": row,
        "COMPANY-ONLY-001": _COMPANY_ONLY_ROW,
    }


def test_company_inventory__materialized__shows_its_row_count_in_the_ui_as_entries(
    vendor_api,
) -> None:
    # The asset adds `entries` to its materialization itself, so the Dagster UI
    # shows how many rows each refresh stored (about 1,300 against the real
    # API) without opening the stored file. The IO manager adds a `path` of its
    # own to the same metadata, holding this run's temporary directory, so the
    # test reads only the `entries` key rather than the whole metadata.
    result = dg.materialize([company_inventory], resources={"vendor_api": vendor_api})

    metadata = result.asset_materializations_for_node("company_inventory")[0].metadata
    assert metadata["entries"] == dg.IntMetadataValue(1)


def test_company_inventory__defined__refreshes_itself_when_it_is_missing() -> None:
    assert company_inventory.automation_conditions_by_key == {
        dg.AssetKey(["company_inventory"]): dg.AutomationCondition.on_missing()
    }


def test_company_inventory_daily_schedule__defined__runs_once_a_day_at_midnight() -> (
    None
):
    assert company_inventory_daily_schedule.cron_schedule == "0 0 * * *"


def test_company_inventory_daily_schedule__defined__is_turned_on_by_default() -> None:
    assert (
        company_inventory_daily_schedule.default_status
        == dg.DefaultScheduleStatus.RUNNING
    )


def test_company_inventory_daily_schedule__defined__runs_a_job_on_that_asset() -> None:
    assert company_inventory_daily_schedule.job.selection == dg.AssetSelection.assets(
        company_inventory
    )
