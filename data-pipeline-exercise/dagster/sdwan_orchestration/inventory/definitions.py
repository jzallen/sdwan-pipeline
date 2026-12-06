"""What the company inventory contributes to a code location.

Registers the asset, the job the schedule runs, and the schedule.
`sdwan_orchestration.definitions` merges this into the code location.

The automation condition sensor that the asset's `on_missing()` condition needs
is registered in `sdwan_orchestration.definitions`, not here, because it
covers every asset in the code location.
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
