"""What the network events contribute to a code location.

Registers the publisher resource, the polled assets, the job one poll run is,
and the sensor that asks for those runs, and the `company_inventory` coverage
check with the job and daily schedule that run it.
`sdwan_orchestration.definitions` merges this into the code location, where the
`company_inventory` asset the polled asset reads is registered by the inventory
package.
"""

import dagster as dg

from .inventory_check import (
    company_inventory_coverage_daily_schedule,
    company_inventory_coverage_job,
    every_row_has_a_vendor_device,
)
from .jobs import (
    network_events_poll_job,
    network_events_poll_sensor,
    network_events_published,
)
from .resources import NetworkEventsPublisherResource

defs = dg.Definitions(
    assets=[network_events_published],
    asset_checks=[every_row_has_a_vendor_device],
    jobs=[network_events_poll_job, company_inventory_coverage_job],
    schedules=[company_inventory_coverage_daily_schedule],
    sensors=[network_events_poll_sensor],
    resources={"network_events_publisher": NetworkEventsPublisherResource()},
)
