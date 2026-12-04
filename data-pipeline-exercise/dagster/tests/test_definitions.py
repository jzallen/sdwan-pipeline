"""The code location still loads, now with the vendor API resource."""

from __future__ import annotations

import dagster as dg
import pytest

from sdwan_orchestration.definitions import defs, pipeline_scaffold
from sdwan_orchestration.settings import SETTINGS
from sdwan_orchestration.vendor_api import VendorApiResource


def test_definitions__loaded__keeps_the_pipeline_scaffold_asset() -> None:
    asset_keys = {
        key.to_user_string() for key in defs.resolve_asset_graph().get_all_asset_keys()
    }

    assert asset_keys == {"pipeline_scaffold"}


def test_definitions__loaded__registers_the_default_vendor_api_resource() -> None:
    assert defs.resources == {"vendor_api": VendorApiResource()}


def test_pipeline_scaffold__materialized__returns_the_settings_snapshot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(SETTINGS, "vendor_api_base", "http://vendor-api.test:8080")
    monkeypatch.setattr(SETTINGS, "kafka_bootstrap", "kafka.test:9093")
    monkeypatch.setattr(SETTINGS, "network_events_topic", "network-events-test")
    monkeypatch.setattr(SETTINGS, "network_incidents_topic", "network-incidents-test")

    result = dg.materialize([pipeline_scaffold], instance=dg.DagsterInstance.ephemeral())

    assert result.output_for_node("pipeline_scaffold") == {
        "vendor_api_base": "http://vendor-api.test:8080",
        "kafka_bootstrap": "kafka.test:9093",
        "network_events_topic": "network-events-test",
        "network_incidents_topic": "network-incidents-test",
    }
