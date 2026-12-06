"""A new producer per batch is safe because `publish` flushes the batch
before returning, so nothing is left buffered in a dropped producer."""

from __future__ import annotations

import dagster as dg

from sdwan_orchestration.settings import SETTINGS

from .publisher import NetworkEventsPublisher
from .schemas import NetworkEventRecord


class NetworkEventsPublisherResource(dg.ConfigurableResource):
    bootstrap_servers: str = SETTINGS.kafka_bootstrap
    topic: str = SETTINGS.network_events_topic

    def publish(self, records: list[NetworkEventRecord]) -> None:
        if not records:
            return
        self._publisher().publish(records)

    def _publisher(self) -> NetworkEventsPublisher:
        return NetworkEventsPublisher.with_kafka_producer(
            bootstrap_servers=self.bootstrap_servers,
            topic=self.topic,
        )
