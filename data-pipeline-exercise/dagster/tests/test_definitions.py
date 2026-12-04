"""The code location still loads, now with the vendor API resource."""

from __future__ import annotations

import dagster as dg

from sdwan_orchestration.definitions import defs, pipeline_scaffold
from sdwan_orchestration.settings import SETTINGS
from sdwan_orchestration.vendor_api import VendorApiResource


def test_the_code_location_keeps_the_pipeline_scaffold_asset() -> None:
    asset_keys = {key.to_user_string() for key in defs.resolve_asset_graph().get_all_asset_keys()}

    assert asset_keys == {"pipeline_scaffold"}


def test_the_vendor_api_resource_resolves_from_the_definitions() -> None:
    resource = defs.resources["vendor_api"]

    assert isinstance(resource, VendorApiResource)
    assert resource.base_url == SETTINGS.vendor_api_base
    assert resource.timeout_seconds == 240.0


def test_the_pipeline_scaffold_asset_still_materializes() -> None:
    result = dg.materialize(
        [pipeline_scaffold],
        instance=dg.DagsterInstance.ephemeral(),
    )

    assert result.success
    assert result.output_for_node("pipeline_scaffold")["vendor_api_base"] == (
        SETTINGS.vendor_api_base
    )
