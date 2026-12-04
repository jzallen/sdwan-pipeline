"""How the Dagster resource is configured and what it passes to the client."""

from __future__ import annotations

import dagster as dg
import pytest
import requests

from sdwan_orchestration.settings import SETTINGS, Settings
from sdwan_orchestration.vendor_api import (
    HTTP_TIMEOUT_SECONDS,
    VendorApiResource,
    VendorHost,
)
from tests.doubles import FakeTransport, json_response
from tests.payloads import COMPANY_INVENTORY, HOST_1_DEVICES, HOST_CATALOG

ENVIRONMENT_BASE_URL = "http://vendor-from-env:9000"


def test_the_resource_defaults_to_the_settings_base_url_and_the_240_second_timeout() -> None:
    resource = VendorApiResource()

    assert resource.base_url == SETTINGS.vendor_api_base
    assert resource.timeout_seconds == HTTP_TIMEOUT_SECONDS
    assert resource.timeout_seconds == 240.0


def test_settings_read_the_base_url_from_vendor_api_base(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("VENDOR_API_BASE", ENVIRONMENT_BASE_URL)

    assert Settings().vendor_api_base == ENVIRONMENT_BASE_URL


def test_the_resource_calls_the_configured_base_url_with_its_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    transport = FakeTransport(json_response(HOST_CATALOG))
    monkeypatch.setattr(requests, "get", transport)

    hosts = VendorApiResource(
        base_url="http://configured:9000/", timeout_seconds=99.0
    ).list_hosts()

    assert transport.requested_url == "http://configured:9000/vendor/hosts"
    assert transport.requested_timeout == 99.0
    assert len(hosts) == len(HOST_CATALOG)


def test_the_resource_fetches_a_hosts_devices(monkeypatch: pytest.MonkeyPatch) -> None:
    transport = FakeTransport(json_response(HOST_1_DEVICES))
    monkeypatch.setattr(requests, "get", transport)

    snapshot = VendorApiResource(base_url="http://configured:9000").fetch_host_devices(
        "host_1"
    )

    assert transport.requested_url == "http://configured:9000/vendor/host_1/devices"
    assert transport.requested_timeout == HTTP_TIMEOUT_SECONDS
    assert snapshot.host == "host_1"


def test_the_resource_fetches_the_company_inventory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    transport = FakeTransport(json_response(COMPANY_INVENTORY))
    monkeypatch.setattr(requests, "get", transport)

    inventory = VendorApiResource(
        base_url="http://configured:9000"
    ).fetch_company_inventory()

    assert transport.requested_url == "http://configured:9000/company/inventory"
    assert len(inventory.devices) == len(COMPANY_INVENTORY["devices"])


def test_an_asset_runs_against_a_fake_vendor_api() -> None:
    """An asset asks `vendor_api` for hosts; a plain object answers it."""

    class FakeVendorApi:
        def list_hosts(self) -> tuple[VendorHost, ...]:
            return (VendorHost("host_1", "/vendor/host_1/devices", 100, 1),)

    @dg.asset(required_resource_keys={"vendor_api"})
    def polled_hosts(context) -> list[str]:
        return [host.host for host in context.resources.vendor_api.list_hosts()]

    result = dg.materialize(
        [polled_hosts],
        resources={"vendor_api": FakeVendorApi()},
        instance=dg.DagsterInstance.ephemeral(),
    )

    assert result.success
    assert result.output_for_node("polled_hosts") == ["host_1"]
