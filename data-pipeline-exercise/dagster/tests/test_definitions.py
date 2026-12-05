"""The code location registers the vendor API resource."""

from __future__ import annotations

from sdwan_orchestration.definitions import defs
from sdwan_orchestration.vendor_api.resource import VendorApiResource


def test_definitions__loaded__registers_the_default_vendor_api_resource() -> None:
    assert defs.resources == {"vendor_api": VendorApiResource()}
