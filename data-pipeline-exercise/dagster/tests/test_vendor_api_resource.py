"""How the Dagster resource is configured and what it passes to the client."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest
import requests

from sdwan_orchestration.settings import SETTINGS, Settings
from sdwan_orchestration.vendor_api import HTTP_TIMEOUT_SECONDS, VendorApiResource
from tests.doubles import FakeSession, json_response
from tests.payloads import COMPANY_INVENTORY, HOST_1_DEVICES, HOST_CATALOG

DAGSTER_ROOT = Path(__file__).resolve().parents[1]
ENVIRONMENT_BASE_URL = "http://vendor-from-env:9000"


def test_the_resource_defaults_to_the_settings_base_url_and_the_240_second_timeout() -> None:
    resource = VendorApiResource()

    assert resource.base_url == SETTINGS.vendor_api_base
    assert resource.timeout_seconds == HTTP_TIMEOUT_SECONDS
    assert resource.timeout_seconds == 240.0


def test_settings_read_the_base_url_from_vendor_api_base(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("VENDOR_API_BASE", ENVIRONMENT_BASE_URL)

    assert Settings().vendor_api_base == ENVIRONMENT_BASE_URL


def test_the_resource_default_follows_vendor_api_base_in_a_fresh_process() -> None:
    """Proves the default comes from settings rather than a literal in the client."""
    script = (
        "from sdwan_orchestration.vendor_api import VendorApiResource;"
        "print(VendorApiResource().base_url)"
    )

    finished = subprocess.run(
        [sys.executable, "-c", script],
        cwd=DAGSTER_ROOT,
        env={**os.environ, "VENDOR_API_BASE": ENVIRONMENT_BASE_URL},
        capture_output=True,
        text=True,
        check=True,
    )

    assert finished.stdout.strip() == ENVIRONMENT_BASE_URL


def test_the_resource_calls_the_configured_base_url_with_its_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = FakeSession(json_response(HOST_CATALOG))
    monkeypatch.setattr(requests, "Session", lambda: session)

    hosts = VendorApiResource(
        base_url="http://configured:9000/", timeout_seconds=99.0
    ).list_hosts()

    assert session.requested_url == "http://configured:9000/vendor/hosts"
    assert session.requested_timeout == 99.0
    assert len(hosts) == len(HOST_CATALOG)


def test_the_resource_fetches_a_hosts_devices(monkeypatch: pytest.MonkeyPatch) -> None:
    session = FakeSession(json_response(HOST_1_DEVICES))
    monkeypatch.setattr(requests, "Session", lambda: session)

    snapshot = VendorApiResource(base_url="http://configured:9000").fetch_host_devices(
        "host_1"
    )

    assert session.requested_url == "http://configured:9000/vendor/host_1/devices"
    assert session.requested_timeout == HTTP_TIMEOUT_SECONDS
    assert snapshot.host == "host_1"


def test_the_resource_fetches_the_company_inventory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = FakeSession(json_response(COMPANY_INVENTORY))
    monkeypatch.setattr(requests, "Session", lambda: session)

    inventory = VendorApiResource(
        base_url="http://configured:9000"
    ).fetch_company_inventory()

    assert session.requested_url == "http://configured:9000/company/inventory"
    assert len(inventory.devices) == len(COMPANY_INVENTORY["devices"])
