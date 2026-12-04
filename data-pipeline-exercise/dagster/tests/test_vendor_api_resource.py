"""How the Dagster resource is configured and what it asks `requests.get` for."""

from __future__ import annotations

import importlib
from unittest.mock import Mock

import pytest
import requests

from sdwan_orchestration.settings import SETTINGS, Settings
from sdwan_orchestration.vendor_api import VendorApiResource


def test_vendor_api_resource__settings_base_url_changed__default_follows_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from sdwan_orchestration.vendor_api import resource as resource_module

    monkeypatch.setattr(SETTINGS, "vendor_api_base", "http://vendor-from-settings:9000")
    try:
        reloaded = importlib.reload(resource_module)
        assert reloaded.VendorApiResource().base_url == "http://vendor-from-settings:9000"
    finally:
        monkeypatch.undo()
        importlib.reload(resource_module)


def test_vendor_api_resource__default__uses_the_240_second_timeout() -> None:
    assert VendorApiResource().timeout_seconds == 240.0


def test_settings__vendor_api_base_set__reads_it_from_the_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("VENDOR_API_BASE", "http://vendor-from-env:9000")

    assert Settings().vendor_api_base == "http://vendor-from-env:9000"


def test_list_hosts__configured_base_url_and_timeout__requests_that_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    get = Mock(return_value=Mock(status_code=200, text="[]", json=Mock(return_value=[])))
    monkeypatch.setattr(requests, "get", get)

    VendorApiResource(
        base_url="http://configured:9000/", timeout_seconds=99.0
    ).list_hosts()

    get.assert_called_once_with("http://configured:9000/vendor/hosts", timeout=99.0)


def test_fetch_host_devices__through_the_resource__requests_the_devices_route(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    get = Mock(return_value=Mock(status_code=200, text="{}", json=Mock(return_value={})))
    monkeypatch.setattr(requests, "get", get)

    VendorApiResource(base_url="http://configured:9000").fetch_host_devices("host_1")

    get.assert_called_once_with(
        "http://configured:9000/vendor/host_1/devices", timeout=240.0
    )


def test_fetch_company_inventory__through_the_resource__requests_the_inventory_route(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    get = Mock(return_value=Mock(status_code=200, text="{}", json=Mock(return_value={})))
    monkeypatch.setattr(requests, "get", get)

    VendorApiResource(base_url="http://configured:9000").fetch_company_inventory()

    get.assert_called_once_with("http://configured:9000/company/inventory", timeout=240.0)
