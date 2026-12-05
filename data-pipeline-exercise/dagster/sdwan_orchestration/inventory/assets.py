"""The company inventory as a Dagster asset, with its check and its schedule.

The asset is a cache. It calls `GET /company/inventory`, which is expensive and
rarely changes, and stores the answer's rows unchanged, keyed by serial
number, through the default IO manager. Every later asset reads the stored
rows, and nothing else calls the inventory route again.

The check beside it answers one question: does a vendor host report every
serial number the inventory lists? It asks each host for its devices, and it
asks them at the same time: the three hosts wait one, two and three minutes
before answering (ADR-0001), so asking them in turn costs the sum of those
waits, about six minutes, while asking them together costs the slowest, about
three. It warns instead of blocking: a `COMPANY-ONLY-*` row is a known fact
about the inventory, not a reason to reject the index.

A host that cannot answer ends the check with that failure, deliberately. The
answer the check gives is "these serial numbers are on no host", and a host
whose devices are unknown would turn its serial numbers into unmatched ones:
a warning naming serial numbers that are in fact fine, and no sign that the
list is incomplete. A failed check run says what happened and can be rerun.

Two Dagster habits shape the signatures below. Dagster checks a declared `dict`
value type with `isinstance`, which a TypedDict refuses, so the asset and the
check say `dict` at the Dagster boundary and name `InventoryIndex` one line in;
and `from __future__ import annotations` hands Dagster the `context` annotation
as text, which it compares against the context classes themselves, so `context`
carries no hint at all.
"""

from __future__ import annotations

from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor

import dagster as dg

from sdwan_orchestration.vendor_api.resource import VendorApiResource
from sdwan_orchestration.vendor_api.schemas import CompanyDevice, VendorDevicesResponse

InventoryIndex = dict[str, CompanyDevice]
"""Every inventory row, unchanged, keyed by its `serialNumber`.

The rows are kept exactly as the API returns them: picking out the fields a
published record needs is enrichment's job. Every row is indexed, including a
`COMPANY-ONLY-*` row no vendor host reports; the check below reports those.
Should the inventory repeat a serial number, the last row wins.
"""

DAILY_AT_MIDNIGHT = "0 0 * * *"
"""The inventory changes with company paperwork, not with device telemetry."""

_MOST_HOSTS_AT_ONCE = 16
"""Enough for every host of the exercise; a bound, not a target."""


@dg.asset(
    description=(
        "Every company inventory row, as the API returns it, keyed by device "
        "serial number, so a poller finds a device's row without calling the "
        "inventory route."
    ),
    automation_condition=dg.AutomationCondition.on_missing(),
)
def company_inventory(context, vendor_api: VendorApiResource) -> dict:
    """Fetch the inventory once and store its rows keyed by serial number."""
    index: InventoryIndex = {
        device["serialNumber"]: device
        for device in vendor_api.fetch_company_inventory()["devices"]
    }
    context.add_output_metadata({"entries": len(index)})
    return index


@dg.asset_check(
    asset=company_inventory,
    blocking=False,
    description=(
        "Warns when the inventory lists a serial number that no vendor host "
        "reports, such as a COMPANY-ONLY-* row."
    ),
)
def inventory_serials_on_vendor_hosts(
    context,
    company_inventory: dict,
    vendor_api: VendorApiResource,
) -> dg.AssetCheckResult:
    """Compare the stored index against the devices every vendor host reports."""
    index: InventoryIndex = company_inventory
    hosts = vendor_api.list_hosts()
    context.log.info("Asking %d vendor hosts for their devices at once.", len(hosts))
    with ThreadPoolExecutor(
        max_workers=min(max(len(hosts), 1), _MOST_HOSTS_AT_ONCE)
    ) as hosts_at_once:
        devices = list(hosts_at_once.map(vendor_api.fetch_host_devices, hosts))
    unmatched = _serials_no_host_reports(index, devices)
    found = {
        "unmatched_serials": unmatched,
        "unmatched_count": len(unmatched),
    }
    if unmatched:
        return dg.AssetCheckResult(
            passed=False,
            severity=dg.AssetCheckSeverity.WARN,
            metadata=found,
        )
    return dg.AssetCheckResult(passed=True, metadata=found)


def _serials_no_host_reports(
    index: InventoryIndex, devices: Iterable[VendorDevicesResponse]
) -> list[str]:
    """The indexed serial numbers absent from every host's device snapshot."""
    reported = {
        edge["serialNumber"] for response in devices for edge in response["edges"]
    }
    return sorted(serial for serial in index if serial not in reported)


company_inventory_refresh_job = dg.define_asset_job(
    name="company_inventory_refresh",
    selection=dg.AssetSelection.assets(company_inventory),
    description="Refetches the company inventory and runs its checks.",
)
"""An asset selection includes the checks defined on its assets, so the daily
run materializes the asset and evaluates the check right after it."""

company_inventory_daily_schedule = dg.ScheduleDefinition(
    name="company_inventory_daily",
    job=company_inventory_refresh_job,
    cron_schedule=DAILY_AT_MIDNIGHT,
    default_status=dg.DefaultScheduleStatus.RUNNING,
    description="Refreshes the company inventory once a day, at midnight UTC.",
)
