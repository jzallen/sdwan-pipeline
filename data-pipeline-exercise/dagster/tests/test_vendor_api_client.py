"""What the vendor API client promises its callers.

Every case drives the client against a fake transport, so no test needs the
live API.
"""

from __future__ import annotations

import inspect

import pytest
import requests

from sdwan_orchestration.vendor_api import (
    HTTP_TIMEOUT_SECONDS,
    VendorApiCallFailed,
    VendorApiClient,
    VendorApiError,
    VendorApiResponseError,
    VendorApiStatusError,
    VendorApiTimeout,
    VendorApiUnreachable,
)
from tests.doubles import FakeTransport, Request, json_response, text_response
from tests.payloads import (
    COMPANY_INVENTORY,
    COMPANY_ONLY_ROW,
    HOST_1_DEVICES,
    HOSTS,
    NEVER_ACTIVATED_EDGE,
)

BASE_URL = "http://vendor-api.test:8080"
HOSTS_URL = f"{BASE_URL}/vendor/hosts"
INVENTORY_URL = f"{BASE_URL}/company/inventory"
SLOWEST_HOST_WAIT_SECONDS = 180

PUBLIC_CALLS = {
    "list_hosts": (),
    "fetch_host_devices": ("host_1",),
    "fetch_company_inventory": (),
}


def client_with(transport: FakeTransport) -> VendorApiClient:
    return VendorApiClient(base_url=BASE_URL, transport=transport)


def test_list_hosts__api_returns_three_hosts__returns_hosts_unchanged() -> None:
    transport = FakeTransport(json_response(HOSTS))

    assert client_with(transport).list_hosts() == HOSTS


def test_list_hosts__default_configuration__requests_the_hosts_route() -> None:
    transport = FakeTransport(json_response(HOSTS))

    client_with(transport).list_hosts()

    assert transport.request == Request(HOSTS_URL, HTTP_TIMEOUT_SECONDS)


def test_fetch_host_devices__host_with_edges__returns_snapshot_unchanged() -> None:
    transport = FakeTransport(json_response(HOST_1_DEVICES))

    assert client_with(transport).fetch_host_devices("host_1") == HOST_1_DEVICES


def test_fetch_host_devices__any_host__requests_that_hosts_devices_route() -> None:
    transport = FakeTransport(json_response(HOST_1_DEVICES))

    client_with(transport).fetch_host_devices("host_1")

    assert transport.request == Request(
        f"{BASE_URL}/vendor/host_1/devices", HTTP_TIMEOUT_SECONDS
    )


def test_fetch_host_devices__never_activated_edge__edge_has_empty_links() -> None:
    transport = FakeTransport(json_response(HOST_1_DEVICES))

    snapshot = client_with(transport).fetch_host_devices("host_1")

    assert snapshot["edges"][1] == NEVER_ACTIVATED_EDGE


def test_fetch_host_devices__default_timeout__allows_slowest_host() -> None:
    transport = FakeTransport(json_response(HOST_1_DEVICES))

    client_with(transport).fetch_host_devices("host_3")

    assert transport.request.timeout >= SLOWEST_HOST_WAIT_SECONDS


def test_fetch_host_devices__configured_timeout__passes_it_to_the_transport() -> None:
    transport = FakeTransport(json_response(HOST_1_DEVICES))

    VendorApiClient(
        base_url=BASE_URL, timeout_seconds=12.5, transport=transport
    ).fetch_host_devices("host_1")

    assert transport.request == Request(f"{BASE_URL}/vendor/host_1/devices", 12.5)


def test_fetch_company_inventory__inventory_with_two_rows__returns_it_unchanged() -> None:
    transport = FakeTransport(json_response(COMPANY_INVENTORY))

    assert client_with(transport).fetch_company_inventory() == COMPANY_INVENTORY


def test_fetch_company_inventory__row_without_vendor_device__returns_that_row() -> None:
    transport = FakeTransport(json_response(COMPANY_INVENTORY))

    inventory = client_with(transport).fetch_company_inventory()

    assert inventory["devices"][1] == COMPANY_ONLY_ROW


def test_fetch_company_inventory__default_configuration__requests_the_inventory_route() -> None:
    transport = FakeTransport(json_response(COMPANY_INVENTORY))

    client_with(transport).fetch_company_inventory()

    assert transport.request == Request(INVENTORY_URL, HTTP_TIMEOUT_SECONDS)


def test_fetch_host_devices__unknown_host__raises_status_error_with_api_message() -> None:
    api_error = {"error": "Unknown host 'host_9'. Call GET /vendor/hosts."}
    transport = FakeTransport(json_response(api_error, status_code=404))

    with pytest.raises(VendorApiStatusError) as refusal:
        client_with(transport).fetch_host_devices("host_9")

    assert refusal.value == VendorApiStatusError(
        url=f"{BASE_URL}/vendor/host_9/devices",
        subject="host 'host_9'",
        status_code=404,
        api_message=api_error["error"],
    )


def test_fetch_host_devices__unknown_host__message_names_the_host() -> None:
    transport = FakeTransport(json_response({"error": "Unknown host"}, status_code=404))

    with pytest.raises(VendorApiStatusError) as refusal:
        client_with(transport).fetch_host_devices("host_9")

    assert "host_9" in str(refusal.value)


def test_fetch_host_devices__server_error__raises_status_error_naming_host() -> None:
    transport = FakeTransport(text_response("Internal Server Error", status_code=500))

    with pytest.raises(VendorApiStatusError) as refusal:
        client_with(transport).fetch_host_devices("host_1")

    assert refusal.value == VendorApiStatusError(
        url=f"{BASE_URL}/vendor/host_1/devices",
        subject="host 'host_1'",
        status_code=500,
        api_message="Internal Server Error",
    )


def test_fetch_company_inventory__server_error__raises_status_error_naming_route() -> None:
    transport = FakeTransport(text_response("Internal Server Error", status_code=500))

    with pytest.raises(VendorApiStatusError) as refusal:
        client_with(transport).fetch_company_inventory()

    assert refusal.value == VendorApiStatusError(
        url=INVENTORY_URL,
        subject="the company inventory",
        status_code=500,
        api_message="Internal Server Error",
    )


def test_fetch_host_devices__call_times_out__raises_timeout_error() -> None:
    transport = FakeTransport(error=requests.Timeout("read timed out"))

    with pytest.raises(VendorApiTimeout) as refusal:
        client_with(transport).fetch_host_devices("host_3")

    assert refusal.value == VendorApiTimeout(
        url=f"{BASE_URL}/vendor/host_3/devices",
        subject="host 'host_3'",
        timeout_seconds=HTTP_TIMEOUT_SECONDS,
    )


def test_fetch_host_devices__call_times_out__message_names_the_timeout_seconds() -> None:
    transport = FakeTransport(error=requests.Timeout("read timed out"))

    with pytest.raises(VendorApiTimeout) as refusal:
        client_with(transport).fetch_host_devices("host_3")

    assert "timed out after 240 s" in str(refusal.value)


def test_list_hosts__connection_refused__raises_unreachable_error() -> None:
    transport = FakeTransport(error=requests.ConnectionError("connection refused"))

    with pytest.raises(VendorApiUnreachable) as refusal:
        client_with(transport).list_hosts()

    assert refusal.value == VendorApiUnreachable(
        url=HOSTS_URL,
        subject="the vendor host catalog",
        cause="connection refused",
    )


def test_list_hosts__other_transport_failure__raises_call_failed_error() -> None:
    transport = FakeTransport(error=requests.TooManyRedirects("too many redirects"))

    with pytest.raises(VendorApiCallFailed) as refusal:
        client_with(transport).list_hosts()

    assert refusal.value == VendorApiCallFailed(
        url=HOSTS_URL,
        subject="the vendor host catalog",
        cause="too many redirects",
    )


def test_list_hosts__body_is_not_json__raises_response_error() -> None:
    transport = FakeTransport(text_response("<html>502 bad gateway</html>"))

    with pytest.raises(VendorApiResponseError) as refusal:
        client_with(transport).list_hosts()

    assert refusal.value == VendorApiResponseError(
        url=HOSTS_URL,
        subject="the vendor host catalog",
        problem="the body is not JSON; it starts with <html>502 bad gateway</html>",
    )


def test_list_hosts__json_object_instead_of_array__raises_response_error() -> None:
    transport = FakeTransport(json_response({"hosts": []}))

    with pytest.raises(VendorApiResponseError) as refusal:
        client_with(transport).list_hosts()

    assert refusal.value == VendorApiResponseError(
        url=HOSTS_URL,
        subject="the vendor host catalog",
        problem="expected a JSON array, got dict",
    )


def test_fetch_host_devices__json_array_instead_of_object__raises_response_error() -> None:
    transport = FakeTransport(json_response([]))

    with pytest.raises(VendorApiResponseError) as refusal:
        client_with(transport).fetch_host_devices("host_1")

    assert refusal.value == VendorApiResponseError(
        url=f"{BASE_URL}/vendor/host_1/devices",
        subject="host 'host_1'",
        problem="expected a JSON object, got list",
    )


@pytest.mark.parametrize(
    "failure",
    [
        requests.Timeout("read timed out"),
        requests.ConnectionError("connection refused"),
        requests.TooManyRedirects("too many redirects"),
    ],
    ids=["timeout", "connection", "other"],
)
@pytest.mark.parametrize("method", sorted(PUBLIC_CALLS))
def test_every_method__transport_raises__raises_a_vendor_api_error(
    method: str, failure: Exception
) -> None:
    client = client_with(FakeTransport(error=failure))

    with pytest.raises(VendorApiError):
        getattr(client, method)(*PUBLIC_CALLS[method])


def test_every_method__public_surface__is_covered_by_the_translation_law() -> None:
    public = {
        name
        for name, _ in inspect.getmembers(VendorApiClient, inspect.isfunction)
        if not name.startswith("_")
    }

    assert public == set(PUBLIC_CALLS)
