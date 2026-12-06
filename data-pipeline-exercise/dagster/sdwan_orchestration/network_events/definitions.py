"""What the network events contribute to a code location.

Registers the default `NetworkEventsPublisherResource` under
`network_events_publisher`, next to the resource it configures, so the code
location merges this in instead of naming the resource itself.
"""

from __future__ import annotations

import dagster as dg

from .resources import NetworkEventsPublisherResource

defs = dg.Definitions(
    resources={"network_events_publisher": NetworkEventsPublisherResource()}
)
