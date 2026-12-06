"""The company inventory as a Dagster asset, with its schedule.

The asset is a cache. `GET /company/inventory` is expensive and rarely
changes, so the asset calls it and stores the answer's rows unchanged, keyed by
serial number, through the default IO manager. Downstream assets read the
stored rows instead of calling the route.

Two Dagster constraints shape the asset's signature:

- The return type is `dict`, not `InventoryIndex`. Dagster type-checks a
  declared output with `isinstance`, which a TypedDict value type refuses.
- `context` has no annotation. With `from __future__ import annotations`,
  Dagster receives the annotation as a string and rejects it.
"""

from __future__ import annotations

import dagster as dg

from sdwan_orchestration.vendor_api.resource import VendorApiResource
from sdwan_orchestration.vendor_api.schemas import CompanyDevice

InventoryIndex = dict[str, CompanyDevice]
"""Every inventory row, unchanged, keyed by its `serialNumber`.

Rows are not reshaped or trimmed. Every row is indexed, including the
`COMPANY-ONLY-*` rows that no vendor host reports. If the inventory repeats a
serial number, the last row wins.
"""

DAILY_AT_MIDNIGHT = "0 0 * * *"
"""Midnight UTC. The inventory changes with company paperwork, not with device
telemetry, so once a day is enough."""


@dg.asset(
    description=(
        "Every company inventory row, as the API returns it, keyed by device "
        "serial number, so a poller finds a device's row without calling the "
        "inventory route."
    ),
    automation_condition=dg.AutomationCondition.on_missing(),
)
def company_inventory(context, vendor_api: VendorApiResource) -> dict:
    """Fetch the inventory and store its rows keyed by serial number."""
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
