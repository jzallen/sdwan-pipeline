"""What the company inventory contributes to a code location.

Registers the asset, the job the schedule runs, and the schedule
itself, next to the code they belong to, so the code location merges this in.

The automation condition sensor the asset's `AutomationCondition` needs is not
here: it covers every asset of the code location, so it belongs to the code
location, in `sdwan_orchestration.definitions`.
"""

from __future__ import annotations

import dagster as dg

from .assets import (
    company_inventory,
    company_inventory_daily_schedule,
    company_inventory_refresh_job,
)

defs = dg.Definitions(
    assets=[company_inventory],
    jobs=[company_inventory_refresh_job],
    schedules=[company_inventory_daily_schedule],
)
