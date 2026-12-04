"""How the Dagster resource is configured and what it passes to the client."""

from __future__ import annotations

import importlib

import dagster as dg
import pytest
import requests

from sdwan_orchestration.settings import SETTINGS, Settings
from sdwan_orchestration.vendor_api import HTTP_TIMEOUT_SECONDS, VendorApiResource
from tests.doubles import FakeTransport, Request, json_response
from tests.payloads import COMPANY_INVENTORY, HOST_1_DEVICES, HOSTS

CONFIGURED_BASE_URL = "http://configured:9000"
ENVIRONMENT_BASE_URL = "http://vendor-from-env:9000"


def test_vendor_api_resource__default__uses_settings_base_url() -> None:
    assert VendorApiResource().base_url == SETTINGS.vendor_api_base


def test_vendor_api_resource__settings_base_url_changed__default_follows_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from sdwan_orchestration.vendor_api import resource as resource_module

    monkeypatch.setattr(SETTINGS, "vendor_api_base", ENVIRONMENT_BASE_URL)
    try:
        reloaded = importlib.reload(resource_module)
        assert reloaded.VendorApiResource().base_url == ENVIRONMENT_BASE_URL
    finally:
        monkeypatch.undo()
        importlib.reload(resource_module)


def test_vendor_api_resource__default__uses_the_240_second_timeout() -> None:
    assert VendorApiResource().timeout_seconds == HTTP_TIMEOUT_SECONDS == 240.0


def test_settings__vendor_api_base_set__reads_it_from_the_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("VENDOR_API_BASE", ENVIRONMENT_BASE_URL)

    assert Settings().vendor_api_base == ENVIRONMENT_BASE_URL


def test_list_hosts__configured_base_url__requests_that_base_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    transport = FakeTransport(json_response(HOSTS))
    monkeypatch.setattr(requests, "get", transport)

    VendorApiResource(base_url=f"{CONFIGURED_BASE_URL}/", timeout_seconds=99.0).list_hosts()

    assert transport.request == Request(f"{CONFIGURED_BASE_URL}/vendor/hosts", 99.0)


def test_list_hosts__through_the_resource__returns_the_payload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(requests, "get", FakeTransport(json_response(HOSTS)))

    assert VendorApiResource(base_url=CONFIGURED_BASE_URL).list_hosts() == HOSTS


def test_fetch_host_devices__through_the_resource__requests_the_devices_route(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    transport = FakeTransport(json_response(HOST_1_DEVICES))
    monkeypatch.setattr(requests, "get", transport)

    VendorApiResource(base_url=CONFIGURED_BASE_URL).fetch_host_devices("host_1")

    assert transport.request == Request(
        f"{CONFIGURED_BASE_URL}/vendor/host_1/devices", HTTP_TIMEOUT_SECONDS
    )


def test_fetch_company_inventory__through_the_resource__requests_the_inventory_route(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    transport = FakeTransport(json_response(COMPANY_INVENTORY))
    monkeypatch.setattr(requests, "get", transport)

    VendorApiResource(base_url=CONFIGURED_BASE_URL).fetch_company_inventory()

    assert transport.request == Request(
        f"{CONFIGURED_BASE_URL}/company/inventory", HTTP_TIMEOUT_SECONDS
    )


def test_asset__fake_vendor_api_resource__materializes_from_the_fake() -> None:
    class FakeVendorApi:
        def list_hosts(self) -> list[dict]:
            return HOSTS

    @dg.asset(required_resource_keys={"vendor_api"})
    def polled_hosts(context) -> list[str]:
        return [host["host"] for host in context.resources.vendor_api.list_hosts()]

    result = dg.materialize(
        [polled_hosts],
        resources={"vendor_api": FakeVendorApi()},
        instance=dg.DagsterInstance.ephemeral(),
    )

    assert result.output_for_node("polled_hosts") == ["host_1", "host_2", "host_3"]
