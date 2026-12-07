"""The company inventory as a Dagster asset, with its schedule.

The asset is a cache. `GET /company/inventory` is expensive and rarely
changes, so the asset calls it and stores the answer's rows unchanged, keyed by
serial number, through the default IO manager. Downstream assets read the
stored rows instead of calling the route.

The asset materializes itself whenever it is missing, so a fresh instance
fetches the inventory without a manual step and the poll sensor stops skipping
its ticks. `AutomationCondition.on_missing()` does not do this: it only fires
for a target that becomes missing after the condition is first evaluated, and
on a fresh instance the inventory is missing from that first evaluation on.
The condition leaves out a run in progress, so one missing inventory asks for
one run, and a failed run, so an unreachable API is not called every 30 s;
the daily schedule or a manual materialization retries it.

The asset's return type is `dict`, not `InventoryIndex`: Dagster type-checks a
declared output with `isinstance`, which a TypedDict value type refuses.

This module must not use `from __future__ import annotations`. Dagster 1.13
compares the `context` annotation with its context classes without resolving
it, so a string annotation fails at import with "Cannot annotate `context`
parameter with type dg.AssetExecutionContext".
"""

import dagster as dg

from sdwan_orchestration.vendor_api.resource import VendorApiResource
from sdwan_orchestration.vendor_api.schemas import InventoryIndex

DAILY_AT_MIDNIGHT = "0 0 * * *"
"""Midnight UTC. The inventory changes with company paperwork, not with device
telemetry, so once a day is enough."""


@dg.asset(
    description=(
        "Every company inventory row, as the API returns it, keyed by device "
        "serial number, so a poller finds a device's row without calling the "
        "inventory route."
    ),
    automation_condition=(
        dg.AutomationCondition.missing()
        & ~dg.AutomationCondition.in_progress()
        & ~dg.AutomationCondition.execution_failed()
    ),
)
def company_inventory(
    context: dg.AssetExecutionContext, vendor_api: VendorApiResource
) -> dict:
    """Fetch the inventory and store its rows keyed by serial number."""
    index: InventoryIndex = {
        device["serialNumber"]: device
        for device in vendor_api.fetch_company_inventory()["devices"]
    }
    context.add_output_metadata({"entries": len(index)})
    return index


company_inventory_refresh_job = dg.define_asset_job(
    name="company_inventory_refresh",
    # Without the asset's checks: the coverage check has its own job and
    # schedule, so the refresh never runs it.
    selection=dg.AssetSelection.assets(company_inventory).without_checks(),
    description="Refetches the company inventory.",
)

company_inventory_daily_schedule = dg.ScheduleDefinition(
    name="company_inventory_daily",
    job=company_inventory_refresh_job,
    cron_schedule=DAILY_AT_MIDNIGHT,
    default_status=dg.DefaultScheduleStatus.RUNNING,
    description="Refreshes the company inventory once a day, at midnight UTC.",
)
