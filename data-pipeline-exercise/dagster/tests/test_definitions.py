"""The code location registers the vendor API resource and the scaffold asset."""

from __future__ import annotations

import dagster as dg

from sdwan_orchestration.definitions import defs
from sdwan_orchestration.vendor_api.resource import VendorApiResource


def test_definitions__loaded__registers_the_default_vendor_api_resource() -> None:
    assert defs.resources == {"vendor_api": VendorApiResource()}


def test_definitions__loaded__keeps_the_pipeline_scaffold_asset() -> None:
    assert [asset.key for asset in defs.assets] == [dg.AssetKey(["pipeline_scaffold"])]
