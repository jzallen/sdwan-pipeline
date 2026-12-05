"""What the Dagster resource asks `requests.get` for."""

from __future__ import annotations

from unittest.mock import Mock

import pytest
import requests

from sdwan_orchestration.vendor_api.resource import VendorApiResource


def test_list_hosts__configured_base_url_and_timeout__requests_that_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    get = Mock(
        return_value=Mock(status_code=200, text="[]", json=Mock(return_value=[]))
    )
    monkeypatch.setattr(requests, "get", get)

    VendorApiResource(
        base_url="http://configured:9000/", timeout_seconds=99.0
    ).list_hosts()

    get.assert_called_once_with("http://configured:9000/vendor/hosts", timeout=99.0)


def test_fetch_host_devices__through_the_resource__requests_the_devices_route(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    get = Mock(
        return_value=Mock(status_code=200, text="{}", json=Mock(return_value={}))
    )
    monkeypatch.setattr(requests, "get", get)

    VendorApiResource(base_url="http://configured:9000").fetch_host_devices(
        {
            "host": "host_1",
            "devicesPath": "/vendor/host_1/devices",
            "deviceCount": 100,
            "delayMinutes": 1,
        }
    )

    get.assert_called_once_with(
        "http://configured:9000/vendor/host_1/devices", timeout=240.0
    )


def test_fetch_company_inventory__through_the_resource__requests_the_inventory_route(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    get = Mock(
        return_value=Mock(status_code=200, text="{}", json=Mock(return_value={}))
    )
    monkeypatch.setattr(requests, "get", get)

    VendorApiResource(base_url="http://configured:9000").fetch_company_inventory()

    get.assert_called_once_with(
        "http://configured:9000/company/inventory", timeout=240.0
    )
