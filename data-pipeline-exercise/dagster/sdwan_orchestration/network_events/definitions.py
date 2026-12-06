"""What the network events contribute to a code location.

Registers the publisher resource, the polled asset, the job one poll run is,
and the schedule that asks for those runs.
`sdwan_orchestration.definitions` merges this into the code location, where the
`company_inventory` asset the polled asset reads is registered by the inventory
package.
"""

import dagster as dg

from .jobs import (
    network_events_poll_job,
    network_events_poll_schedule,
    network_events_published,
)
from .resources import NetworkEventsPublisherResource

defs = dg.Definitions(
    assets=[network_events_published],
    jobs=[network_events_poll_job],
    schedules=[network_events_poll_schedule],
    resources={"network_events_publisher": NetworkEventsPublisherResource()},
)
