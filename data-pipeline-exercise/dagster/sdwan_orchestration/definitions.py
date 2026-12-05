"""The code location: the definitions every package of this project brings.

Each package keeps its own `definitions` module next to the code it registers,
and this module merges them, so adding a package changes one import and one
argument here.

What this module adds itself is `default_automation_condition_sensor`, the one
sensor that evaluates the automation condition of every asset in the code
location. Dagster 1.13 adds that sensor on its own as soon as an asset carries
an automation condition, but with `DefaultSensorStatus.STOPPED`, and this
deployment sets no `auto_materialize` in dagster.yaml to change that: an
`AutomationCondition.on_missing()` would then never fire until somebody turned
the sensor on in the UI. Declaring it under the same name replaces that stopped
default with a running one. It lives here rather than in one package because it
targets every asset, and two packages declaring the same sensor name would
collide.
"""

from __future__ import annotations

import dagster as dg

# Import the module, not its `defs`: Dagster refuses a module with two
# `Definitions` at module scope.
from sdwan_orchestration.inventory import definitions as inventory_definitions
from sdwan_orchestration.vendor_api import definitions as vendor_api_definitions

automation_condition_sensor = dg.AutomationConditionSensorDefinition(
    "default_automation_condition_sensor",
    target=dg.AssetSelection.all(),
    default_status=dg.DefaultSensorStatus.RUNNING,
)

defs = dg.Definitions.merge(
    vendor_api_definitions.defs,
    inventory_definitions.defs,
    dg.Definitions(sensors=[automation_condition_sensor]),
)
