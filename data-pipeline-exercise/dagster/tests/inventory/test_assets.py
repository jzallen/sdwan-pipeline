"""What the inventory asset stores, what its check reports, when it refreshes.

The `vendor_api` fixture (tests/conftest.py) answers from fixed scenarios, so
these tests never reach HTTP.
"""

from __future__ import annotations

import threading
from unittest import mock

import dagster as dg
import pytest

from sdwan_orchestration.inventory.assets import (
    company_inventory,
    company_inventory_daily_schedule,
    inventory_serials_on_vendor_hosts,
)
from sdwan_orchestration.vendor_api.errors import VendorApiUnreachable

_HOSTS_TOGETHER_SECONDS = 10.0
"""How long one host's fetch waits for the others before it gives up."""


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


def test_company_inventory__materialized__stores_each_row_unchanged_by_serial(
    vendor_api,
) -> None:
    rows = vendor_api.fetch_company_inventory()["devices"]

    result = dg.materialize([company_inventory], resources={"vendor_api": vendor_api})

    assert result.output_for_node("company_inventory") == {
        "SIM-1-00021": rows[0],
        "COMPANY-ONLY-001": rows[1],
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
    assert metadata["entries"] == dg.IntMetadataValue(2)


def test_company_inventory__materialized_with_its_check__warns_and_still_succeeds(
    vendor_api,
) -> None:
    result = dg.materialize(
        [company_inventory, inventory_serials_on_vendor_hosts],
        resources={"vendor_api": vendor_api},
    )

    assert result.success
    assert [
        (evaluation.passed, evaluation.severity)
        for evaluation in result.get_asset_check_evaluations()
    ] == [(False, dg.AssetCheckSeverity.WARN)]


def test_company_inventory__defined__refreshes_itself_when_it_is_missing() -> None:
    assert company_inventory.automation_conditions_by_key == {
        dg.AssetKey(["company_inventory"]): dg.AutomationCondition.on_missing()
    }


def test_inventory_serials_on_vendor_hosts__serial_on_no_host__warns_of_it(
    vendor_api,
) -> None:
    rows = vendor_api.fetch_company_inventory()["devices"]

    result = inventory_serials_on_vendor_hosts(
        dg.build_asset_check_context(resources={"vendor_api": vendor_api}),
        {"SIM-1-00021": rows[0], "COMPANY-ONLY-001": rows[1]},
    )

    assert result == dg.AssetCheckResult(
        passed=False,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={
            "unmatched_serials": ["COMPANY-ONLY-001"],
            "unmatched_count": 1,
        },
    )


def test_inventory_serials_on_vendor_hosts__every_serial_on_a_host__passes(
    vendor_api,
) -> None:
    rows = vendor_api.fetch_company_inventory()["devices"]

    result = inventory_serials_on_vendor_hosts(
        dg.build_asset_check_context(resources={"vendor_api": vendor_api}),
        {"SIM-1-00021": rows[0]},
    )

    assert result == dg.AssetCheckResult(
        passed=True,
        metadata={"unmatched_serials": [], "unmatched_count": 0},
    )


def test_inventory_serials_on_vendor_hosts__host_that_cannot_answer__fails(
    vendor_api,
) -> None:
    vendor_api.host_names = ["host_1", "host_unreachable"]
    rows = vendor_api.fetch_company_inventory()["devices"]

    with pytest.raises(VendorApiUnreachable):
        inventory_serials_on_vendor_hosts(
            dg.build_asset_check_context(resources={"vendor_api": vendor_api}),
            {"SIM-1-00021": rows[0]},
        )


def test_inventory_serials_on_vendor_hosts__several_hosts__fetches_them_together(
    vendor_api,
) -> None:
    # Each fetch waits at a barrier for the other; the wait only ends, and the
    # check only finishes, if the check fetches both hosts at the same time.
    vendor_api.host_names = ["host_1", "host_1"]
    both_fetching = threading.Barrier(2, timeout=_HOSTS_TOGETHER_SECONDS)
    fetch_host_devices = vendor_api.fetch_host_devices

    def fetch_once_both_are_fetching(host):
        both_fetching.wait()
        return fetch_host_devices(host)

    vendor_api.fetch_host_devices = fetch_once_both_are_fetching
    rows = vendor_api.fetch_company_inventory()["devices"]

    result = inventory_serials_on_vendor_hosts(
        dg.build_asset_check_context(resources={"vendor_api": vendor_api}),
        {"SIM-1-00021": rows[0]},
    )

    assert result.passed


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
