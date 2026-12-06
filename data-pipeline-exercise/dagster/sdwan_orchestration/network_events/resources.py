"""The `network-events` topic as a Dagster resource.

Builds the publisher from configuration, so an asset hands over its records
without knowing a bootstrap server, a topic or `confluent_kafka`.

Each call with records builds its own producer, publishes the batch and flushes
it before returning, so no record is left buffered in a producer nobody holds
any more. An empty batch builds no producer and opens no connection.
A test or a job swaps in a fake by registering another object with a `publish`
method under `network_events_publisher`.
"""

from __future__ import annotations

import dagster as dg

from sdwan_orchestration.settings import SETTINGS

from .publisher import NetworkEventsPublisher
from .schemas import NetworkEventRecord


class NetworkEventsPublisherResource(dg.ConfigurableResource):
    """Configurable handle on the `network-events` topic.

    `bootstrap_servers` defaults to SETTINGS.kafka_bootstrap (KAFKA_BOOTSTRAP)
    and `topic` to SETTINGS.network_events_topic (NETWORK_EVENTS_TOPIC).
    """

    bootstrap_servers: str = SETTINGS.kafka_bootstrap
    topic: str = SETTINGS.network_events_topic

    def publish(self, records: list[NetworkEventRecord]) -> None:
        if not records:
            return
        self._publisher().publish(records)

    def _publisher(self) -> NetworkEventsPublisher:
        return NetworkEventsPublisher.over_kafka(
            bootstrap_servers=self.bootstrap_servers,
            topic=self.topic,
        )
