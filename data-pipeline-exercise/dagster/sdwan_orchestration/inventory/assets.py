"""The company inventory as a Dagster asset, with its schedule.

The asset is a cache. It calls `GET /company/inventory`, which is expensive and
rarely changes, and stores the answer's rows unchanged, keyed by serial
number, through the default IO manager. Every later asset reads the stored
rows, and nothing else calls the inventory route again.

Two Dagster habits shape the signatures below. Dagster checks a declared `dict`
value type with `isinstance`, which a TypedDict refuses, so the asset says
`dict` at the Dagster boundary and name `InventoryIndex` one line in;
and `from __future__ import annotations` hands Dagster the `context` annotation
as text, which it compares against the context classes themselves, so `context`
carries no hint at all.
"""

from __future__ import annotations

import dagster as dg

from sdwan_orchestration.vendor_api.resource import VendorApiResource
from sdwan_orchestration.vendor_api.schemas import CompanyDevice

InventoryIndex = dict[str, CompanyDevice]
"""Every inventory row, unchanged, keyed by its `serialNumber`.

The rows are kept exactly as the API returns them: picking out the fields a
published record needs is enrichment's job. Every row is indexed, including a
`COMPANY-ONLY-*` row no vendor host reports: it never matches an edge, so it
is never published.
Should the inventory repeat a serial number, the last row wins.
"""

DAILY_AT_MIDNIGHT = "0 0 * * *"
"""The inventory changes with company paperwork, not with device telemetry."""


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


company_inventory_refresh_job = dg.define_asset_job(
    name="company_inventory_refresh",
    selection=dg.AssetSelection.assets(company_inventory),
    description="Refetches the company inventory.",
)

company_inventory_daily_schedule = dg.ScheduleDefinition(
    name="company_inventory_daily",
    job=company_inventory_refresh_job,
    cron_schedule=DAILY_AT_MIDNIGHT,
    default_status=dg.DefaultScheduleStatus.RUNNING,
    description="Refreshes the company inventory once a day, at midnight UTC.",
)
