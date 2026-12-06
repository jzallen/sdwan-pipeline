from __future__ import annotations

import dagster as dg

from .resources import NetworkEventsPublisherResource

defs = dg.Definitions(
    resources={"network_events_publisher": NetworkEventsPublisherResource()}
)
