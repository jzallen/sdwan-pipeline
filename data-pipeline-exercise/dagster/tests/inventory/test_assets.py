"""What the inventory asset stores, what its check reports, when it refreshes.

The fake below answers the three vendor API methods from literals, so these
tests never reach HTTP; `FakeVendorApi` also counts the inventory calls, since
one materialization must call that route exactly once.
"""

from __future__ import annotations

import threading

import dagster as dg
import pytest

from sdwan_orchestration.inventory.assets import (
    company_inventory,
    company_inventory_daily_schedule,
    inventory_serials_on_vendor_hosts,
)
from sdwan_orchestration.inventory.index import build_inventory_index
from sdwan_orchestration.vendor_api.errors import VendorApiError, VendorApiUnreachable
from sdwan_orchestration.vendor_api.schemas import (
    CompanyInventoryResponse,
    VendorDevicesResponse,
    VendorHost,
)

_HOSTS_TOGETHER_SECONDS = 10.0
"""How long one host's fetch waits for the others before it gives up."""


class FakeVendorApi:
    """The three vendor API methods, answering from the given literals.

    `answers_by_host` maps a host name to the snapshot that host answers with,
    or to the `VendorApiError` that host raises instead. Pass `fetch_together`
    to make every host fetch wait for all the others: the wait only ends if the
    check fetches them at the same time.
    """

    def __init__(
        self,
        inventory: CompanyInventoryResponse,
        answers_by_host: dict[str, VendorDevicesResponse | VendorApiError]
        | None = None,
        fetch_together: threading.Barrier | None = None,
    ) -> None:
        self._inventory = inventory
        self._answers_by_host = answers_by_host or {}
        self._fetch_together = fetch_together
        self.inventory_calls = 0
        self.fetched_hosts: list[str] = []

    def list_hosts(self) -> list[VendorHost]:
        return [
            {
                "host": host,
                "devicesPath": f"/vendor/{host}/devices",
                "deviceCount": _device_count(answer),
                "delayMinutes": 0,
            }
            for host, answer in self._answers_by_host.items()
        ]

    def fetch_host_devices(self, host: VendorHost) -> VendorDevicesResponse:
        if self._fetch_together is not None:
            self._fetch_together.wait()
        self.fetched_hosts.append(host["host"])
        answer = self._answers_by_host[host["host"]]
        if isinstance(answer, VendorApiError):
            raise answer
        return answer

    def fetch_company_inventory(self) -> CompanyInventoryResponse:
        self.inventory_calls += 1
        return self._inventory


def _device_count(answer: VendorDevicesResponse | VendorApiError) -> int:
    """What `list_hosts` claims for a host; a failing host claims nothing."""
    return 0 if isinstance(answer, VendorApiError) else len(answer["edges"])


def _inventory_of(*serial_numbers: str) -> CompanyInventoryResponse:
    """An inventory row per serial number, with one circuit each."""
    return {
        "observedAt": "2026-03-04T09:00:00Z",
        "devices": [
            {
                "serialNumber": serial_number,
                "edgeId": 1000021,
                "companyId": "C-CONTOSO",
                "companyName": "Contoso Logistics",
                "siteId": "SITE-1021",
                "siteName": "Dallas site 1021",
                "city": "Dallas",
                "region": "Texas",
                "utcOffsetHours": -5,
                "managementStatus": "Managed",
                "serviceTier": "Silver",
                "links": [
                    {
                        "interface": "GE1",
                        "circuitId": f"CKT-{serial_number}-GE1",
                        "carrier": "Metro Fiber",
                        "displayName": "Dallas primary",
                    }
                ],
            }
            for serial_number in serial_numbers
        ],
    }


def _host_reporting(host: str, *serial_numbers: str) -> VendorDevicesResponse:
    """One host's snapshot, reporting an edge per serial number."""
    return {
        "host": host,
        "observedAt": "2026-03-04T09:05:00Z",
        "edges": [
            {
                "id": 1000021,
                "serialNumber": serial_number,
                "name": "edge",
                "modelNumber": "edge610",
                "edgeState": "CONNECTED",
                "edgeStateTime": "2026-03-04T08:00:00Z",
                "lastContact": "2026-03-04T09:04:00Z",
                "serviceState": "IN_SERVICE",
                "logicalId": f"LOGICAL-{serial_number}",
                "vendorSiteId": 21,
                "links": [],
            }
            for serial_number in serial_numbers
        ],
    }


def test_company_inventory__materialized__calls_the_inventory_route_once() -> None:
    vendor_api = FakeVendorApi(_inventory_of("SIM-1-00021"))

    dg.materialize([company_inventory], resources={"vendor_api": vendor_api})

    assert vendor_api.inventory_calls == 1


def test_company_inventory__materialized__stores_the_index_of_the_inventory() -> None:
    result = dg.materialize(
        [company_inventory],
        resources={"vendor_api": FakeVendorApi(_inventory_of("SIM-1-00021"))},
    )

    assert result.output_for_node("company_inventory") == {
        "SIM-1-00021": {
            "serialNumber": "SIM-1-00021",
            "edgeId": 1000021,
            "companyId": "C-CONTOSO",
            "companyName": "Contoso Logistics",
            "siteId": "SITE-1021",
            "siteName": "Dallas site 1021",
            "city": "Dallas",
            "region": "Texas",
            "utcOffsetHours": -5,
            "managementStatus": "Managed",
            "serviceTier": "Silver",
            "links": [
                {
                    "interface": "GE1",
                    "circuitId": "CKT-SIM-1-00021-GE1",
                    "carrier": "Metro Fiber",
                    "displayName": "Dallas primary",
                }
            ],
        }
    }


def test_company_inventory__materialized__reports_how_many_entries_it_stored() -> None:
    result = dg.materialize(
        [company_inventory],
        resources={
            "vendor_api": FakeVendorApi(
                _inventory_of("SIM-1-00021", "COMPANY-ONLY-001")
            )
        },
    )

    # The IO manager adds a `path` of its own to the same metadata, with the
    # temporary directory of this run in it, so this reads out the one entry
    # the asset itself writes.
    metadata = result.asset_materializations_for_node("company_inventory")[0].metadata
    assert metadata["entries"] == dg.IntMetadataValue(2)


def test_company_inventory__materialized_with_its_check__warns_and_still_succeeds() -> (
    None
):
    vendor_api = FakeVendorApi(
        _inventory_of("SIM-1-00021", "COMPANY-ONLY-001"),
        {"host_1": _host_reporting("host_1", "SIM-1-00021")},
    )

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


def test_inventory_serials_on_vendor_hosts__serial_on_no_host__warns_of_it() -> None:
    vendor_api = FakeVendorApi(
        _inventory_of("SIM-1-00021", "COMPANY-ONLY-001"),
        {"host_1": _host_reporting("host_1", "SIM-1-00021")},
    )
    index = build_inventory_index(_inventory_of("SIM-1-00021", "COMPANY-ONLY-001"))

    result = inventory_serials_on_vendor_hosts(
        dg.build_asset_check_context(resources={"vendor_api": vendor_api}), index
    )

    assert result == dg.AssetCheckResult(
        passed=False,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={
            "unmatched_serials": ["COMPANY-ONLY-001"],
            "unmatched_count": 1,
        },
    )


def test_inventory_serials_on_vendor_hosts__host_that_cannot_answer__fails() -> None:
    vendor_api = FakeVendorApi(
        _inventory_of("SIM-1-00021", "SIM-2-00022"),
        {
            "host_1": _host_reporting("host_1", "SIM-1-00021"),
            "host_2": VendorApiUnreachable(
                "http://vendor-api:8080/vendor/host_2/devices",
                "host 'host_2'",
                "connection refused",
            ),
        },
    )

    with pytest.raises(VendorApiUnreachable):
        inventory_serials_on_vendor_hosts(
            dg.build_asset_check_context(resources={"vendor_api": vendor_api}),
            build_inventory_index(_inventory_of("SIM-1-00021", "SIM-2-00022")),
        )


def test_inventory_serials_on_vendor_hosts__every_serial_on_a_host__passes() -> None:
    vendor_api = FakeVendorApi(
        _inventory_of("SIM-1-00021", "SIM-2-00022"),
        {
            "host_1": _host_reporting("host_1", "SIM-1-00021"),
            "host_2": _host_reporting("host_2", "SIM-2-00022"),
        },
    )
    index = build_inventory_index(_inventory_of("SIM-1-00021", "SIM-2-00022"))

    result = inventory_serials_on_vendor_hosts(
        dg.build_asset_check_context(resources={"vendor_api": vendor_api}), index
    )

    assert result == dg.AssetCheckResult(
        passed=True,
        metadata={"unmatched_serials": [], "unmatched_count": 0},
    )


def test_inventory_serials_on_vendor_hosts__several_hosts__fetches_them_together() -> (
    None
):
    vendor_api = FakeVendorApi(
        _inventory_of("SIM-1-00021"),
        {
            "host_1": _host_reporting("host_1", "SIM-1-00021"),
            "host_slow": _host_reporting("host_slow"),
        },
        fetch_together=threading.Barrier(2, timeout=_HOSTS_TOGETHER_SECONDS),
    )

    inventory_serials_on_vendor_hosts(
        dg.build_asset_check_context(resources={"vendor_api": vendor_api}),
        build_inventory_index(_inventory_of("SIM-1-00021")),
    )

    assert sorted(vendor_api.fetched_hosts) == ["host_1", "host_slow"]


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
