"""The code location: the definitions every package of this project brings.

Each package keeps its own `definitions` module, and this module merges them.

This module also registers `default_automation_condition_sensor`, which
evaluates the automation conditions of every asset in the code location.
Dagster 1.13 creates that sensor automatically, but stopped, and dagster.yaml
doesn't turn it on, so the `company_inventory` automation condition would
never fire until someone started the sensor in the UI. Declaring it under the same name
replaces the stopped default with a running one. It lives here, not in a
package, because it targets every asset and two packages declaring the same
sensor name would collide.
"""

import dagster as dg

# Import the module, not its `defs`: Dagster refuses a module with two
# `Definitions` at module scope.
from sdwan_orchestration.inventory import definitions as inventory_definitions
from sdwan_orchestration.network_events import definitions as network_events_definitions
from sdwan_orchestration.vendor_api import definitions as vendor_api_definitions

automation_condition_sensor = dg.AutomationConditionSensorDefinition(
    "default_automation_condition_sensor",
    target=dg.AssetSelection.all(),
    default_status=dg.DefaultSensorStatus.RUNNING,
)

defs = dg.Definitions.merge(
    vendor_api_definitions.defs,
    inventory_definitions.defs,
    network_events_definitions.defs,
    dg.Definitions(sensors=[automation_condition_sensor]),
)
