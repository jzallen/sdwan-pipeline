"""What the vendor API client promises its callers.

Every case drives the client against a fake transport, so no test needs the live
API.
"""

from __future__ import annotations

import inspect
from datetime import datetime, timedelta, timezone

import pytest
import requests

from sdwan_orchestration.vendor_api import (
    HTTP_TIMEOUT_SECONDS,
    CompanyDevice,
    CompanyLink,
    EdgeLink,
    EdgeState,
    LinkState,
    VendorApiClient,
    VendorApiError,
    VendorApiResponseError,
    VendorApiStatusError,
    VendorApiTimeout,
    VendorApiUnreachable,
    VendorHost,
)
from tests.doubles import FakeTransport, json_response, text_response
from tests.payloads import (
    COMPANY_INVENTORY,
    HOST_1_DEVICES,
    HOST_CATALOG,
    NEVER_ACTIVATED_EDGE,
)

BASE_URL = "http://vendor-api.test:8080"
SLOWEST_HOST_WAIT_SECONDS = 180

# Two snapshot times, three edge state times, four link last-active times.
EXPECTED_TIMESTAMP_COUNT = 9

PUBLIC_CALLS = {
    "list_hosts": (),
    "fetch_host_devices": ("host_1",),
    "fetch_company_inventory": (),
}


def client_with(transport: FakeTransport) -> VendorApiClient:
    return VendorApiClient(base_url=BASE_URL, transport=transport)


def utc(
    year: int,
    month: int,
    day: int,
    hour: int = 0,
    minute: int = 0,
    second: int = 0,
) -> datetime:
    return datetime(year, month, day, hour, minute, second, tzinfo=timezone.utc)


def test_lists_every_host_with_its_devices_path_and_delay() -> None:
    transport = FakeTransport(json_response(HOST_CATALOG))

    hosts = client_with(transport).list_hosts()

    assert transport.requested_url == f"{BASE_URL}/vendor/hosts"
    assert len(hosts) == len(HOST_CATALOG)
    assert hosts == (
        VendorHost("host_1", "/vendor/host_1/devices", 100, 1),
        VendorHost("host_2", "/vendor/host_2/devices", 200, 2),
        VendorHost("host_3", "/vendor/host_3/devices", 1000, 3),
    )


def test_fetches_a_hosts_devices_with_their_links_and_the_snapshot_time() -> None:
    transport = FakeTransport(json_response(HOST_1_DEVICES))

    snapshot = client_with(transport).fetch_host_devices("host_1")

    assert transport.requested_url == f"{BASE_URL}/vendor/host_1/devices"
    assert snapshot.host == "host_1"
    assert snapshot.observed_at == utc(2026, 12, 4, 10, 15, 30)
    assert len(snapshot.edges) == len(HOST_1_DEVICES["edges"])

    connected = snapshot.edges[0]
    assert connected.serial_number == "SIM-1-00021"
    assert connected.edge_state is EdgeState.CONNECTED
    assert connected.edge_state_time == utc(2026, 9, 1)
    assert connected.links == (
        EdgeLink("GE1", LinkState.STABLE, utc(2026, 12, 4, 10, 15, 30)),
        EdgeLink("GE2", LinkState.DISCONNECTED, utc(2026, 12, 4, 10, 6)),
    )

    offline = snapshot.edges[1]
    assert offline.edge_state is EdgeState.OFFLINE
    assert tuple(link.state for link in offline.links) == (
        LinkState.DISCONNECTED,
        LinkState.DISCONNECTED,
    )


def test_a_never_activated_device_parses_with_no_links() -> None:
    payload = {
        "host": "host_1",
        "observedAt": "2026-12-04T10:15:30Z",
        "edges": [NEVER_ACTIVATED_EDGE],
    }
    transport = FakeTransport(json_response(payload))

    snapshot = client_with(transport).fetch_host_devices("host_1")

    assert len(snapshot.edges) == len(payload["edges"])
    never_activated = snapshot.edges[0]
    assert never_activated.serial_number == "SIM-1-00020"
    assert never_activated.edge_state is EdgeState.NEVER_ACTIVATED
    assert never_activated.edge_state_time == utc(2026, 9, 1)
    assert never_activated.links == ()


def test_fetches_every_inventory_row_including_a_row_with_no_vendor_device() -> None:
    transport = FakeTransport(json_response(COMPANY_INVENTORY))

    inventory = client_with(transport).fetch_company_inventory()

    assert transport.requested_url == f"{BASE_URL}/company/inventory"
    assert inventory.observed_at == utc(2026, 12, 4, 10, 15, 30)
    assert len(inventory.devices) == len(COMPANY_INVENTORY["devices"])
    assert [device.serial_number for device in inventory.devices] == [
        "SIM-1-00021",
        "COMPANY-ONLY-001",
    ]
    assert inventory.devices[1] == CompanyDevice(
        serial_number="COMPANY-ONLY-001",
        edge_id=9000001,
        company_id="C-DATUM",
        company_name="Datum Research",
        site_id="SITE-9001",
        site_name="Reykjavik site 9001",
        city="Reykjavik",
        region="Iceland",
        utc_offset_hours=0,
        management_status="Unmanaged",
        service_tier="Silver",
        links=(
            CompanyLink(
                "GE1", "CKT-COMPANY-ONLY-001-GE1", "Metro Fiber", "Reykjavik primary"
            ),
            CompanyLink(
                "GE2", "CKT-COMPANY-ONLY-001-GE2", "Coast Cable", "Reykjavik backup"
            ),
        ),
    )


def test_every_parsed_timestamp_is_an_aware_utc_datetime() -> None:
    snapshot = client_with(FakeTransport(json_response(HOST_1_DEVICES))).fetch_host_devices(
        "host_1"
    )
    inventory = client_with(
        FakeTransport(json_response(COMPANY_INVENTORY))
    ).fetch_company_inventory()

    moments = [
        snapshot.observed_at,
        inventory.observed_at,
        *(edge.edge_state_time for edge in snapshot.edges),
        *(link.last_active for edge in snapshot.edges for link in edge.links),
    ]

    assert len(moments) == EXPECTED_TIMESTAMP_COUNT
    assert [moment for moment in moments if moment.utcoffset() != timedelta(0)] == []


def test_an_unknown_host_raises_an_error_naming_the_host_and_the_api_message() -> None:
    api_error = {"error": "Unknown host 'host_9'. Call GET /vendor/hosts."}
    transport = FakeTransport(json_response(api_error, status_code=404))

    with pytest.raises(VendorApiStatusError) as refusal:
        client_with(transport).fetch_host_devices("host_9")

    message = str(refusal.value)
    assert refusal.value.status_code == 404
    assert "host_9" in message
    assert f"{BASE_URL}/vendor/host_9/devices" in message
    assert api_error["error"] in message
    assert f"curl -s {BASE_URL}/vendor/hosts" in message


def test_a_server_error_raises_an_error_naming_the_route() -> None:
    transport = FakeTransport(text_response("Internal Server Error", status_code=500))

    with pytest.raises(VendorApiStatusError) as refusal:
        client_with(transport).fetch_company_inventory()

    message = str(refusal.value)
    assert refusal.value.status_code == 500
    assert f"{BASE_URL}/company/inventory" in message
    assert "company inventory" in message
    assert "HTTP 500" in message
    assert "docker compose logs vendor-api" in message


def test_another_client_side_status_blames_neither_side_falsely() -> None:
    transport = FakeTransport(text_response("Too Many Requests", status_code=429))

    with pytest.raises(VendorApiStatusError) as refusal:
        client_with(transport).list_hosts()

    message = str(refusal.value)
    assert refusal.value.status_code == 429
    assert "HTTP 429" in message
    assert "rejected the request as this client sent it" in message
    assert "failure of its own" not in message
    assert "docker compose logs vendor-api" not in message
    assert f"curl -s -i {BASE_URL}/vendor/hosts" in message


def test_a_timed_out_call_names_the_host_and_the_timeout_seconds() -> None:
    transport = FakeTransport(error=requests.Timeout("read timed out"))

    with pytest.raises(VendorApiTimeout) as refusal:
        client_with(transport).fetch_host_devices("host_3")

    message = str(refusal.value)
    assert "host_3" in message
    assert "timed out after 240 s" in message
    assert transport.requested_timeout == HTTP_TIMEOUT_SECONDS


def test_the_default_timeout_outlasts_the_slowest_host() -> None:
    assert HTTP_TIMEOUT_SECONDS == 240.0
    transport = FakeTransport(json_response({**HOST_1_DEVICES, "host": "host_3"}))

    client_with(transport).fetch_host_devices("host_3")

    assert transport.requested_timeout >= SLOWEST_HOST_WAIT_SECONDS


def test_a_configured_timeout_reaches_requests() -> None:
    transport = FakeTransport(json_response(HOST_CATALOG))

    VendorApiClient(base_url=BASE_URL, timeout_seconds=12.5, transport=transport).list_hosts()

    assert transport.requested_timeout == 12.5


def test_a_refused_connection_names_the_base_url_and_how_to_start_the_api() -> None:
    transport = FakeTransport(error=requests.ConnectionError("connection refused"))

    with pytest.raises(VendorApiUnreachable) as refusal:
        client_with(transport).list_hosts()

    message = str(refusal.value)
    assert f"{BASE_URL}/vendor/hosts" in message
    assert "docker compose up -d vendor-api" in message
    assert "VENDOR_API_BASE" in message


def test_a_body_that_is_not_json_is_refused_with_the_route_and_the_body_start() -> None:
    transport = FakeTransport(text_response("<html>502 bad gateway</html>"))

    with pytest.raises(VendorApiResponseError) as refusal:
        client_with(transport).list_hosts()

    message = str(refusal.value)
    assert f"{BASE_URL}/vendor/hosts" in message
    assert "502 bad gateway" in message
    assert "VENDOR_API_BASE" in message


def test_a_host_catalog_that_is_not_an_array_is_refused() -> None:
    transport = FakeTransport(json_response({"hosts": []}))

    with pytest.raises(VendorApiResponseError) as refusal:
        client_with(transport).list_hosts()

    assert "expected a JSON array" in str(refusal.value)


def test_a_snapshot_time_in_another_format_is_refused_with_its_location() -> None:
    payload = {**HOST_1_DEVICES, "observedAt": "2026-12-04 10:15:30"}
    transport = FakeTransport(json_response(payload))

    with pytest.raises(VendorApiResponseError) as refusal:
        client_with(transport).fetch_host_devices("host_1")

    message = str(refusal.value)
    assert f"{BASE_URL}/vendor/host_1/devices" in message
    assert "response.observedAt: expected a UTC timestamp like" in message
    assert "'2026-12-04 10:15:30'" in message
    assert "parsing.py" in message


def test_an_unknown_edge_state_is_refused_with_the_accepted_values() -> None:
    edges = [{**HOST_1_DEVICES["edges"][0]}, {**HOST_1_DEVICES["edges"][1], "edgeState": "SLEEPING"}]
    transport = FakeTransport(json_response({**HOST_1_DEVICES, "edges": edges}))

    with pytest.raises(VendorApiResponseError) as refusal:
        client_with(transport).fetch_host_devices("host_1")

    assert (
        "response.edges[1].edgeState: expected one of "
        "CONNECTED, OFFLINE, NEVER_ACTIVATED, got 'SLEEPING'"
    ) in str(refusal.value)


def test_an_unknown_link_state_is_refused_with_its_location() -> None:
    edge = {
        "serialNumber": "SIM-1-00001",
        "edgeState": "OFFLINE",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "links": [
            {"interface": "GE1", "state": "FLAPPING", "lastActive": "2026-09-01T00:00:00Z"}
        ],
    }
    transport = FakeTransport(json_response({**HOST_1_DEVICES, "edges": [edge]}))

    with pytest.raises(VendorApiResponseError) as refusal:
        client_with(transport).fetch_host_devices("host_1")

    assert (
        "response.edges[0].links[0].state: expected one of STABLE, DISCONNECTED"
    ) in str(refusal.value)


def test_a_missing_edge_field_is_refused_with_its_location() -> None:
    edge = {k: v for k, v in HOST_1_DEVICES["edges"][1].items() if k != "serialNumber"}
    transport = FakeTransport(json_response({**HOST_1_DEVICES, "edges": [edge]}))

    with pytest.raises(VendorApiResponseError) as refusal:
        client_with(transport).fetch_host_devices("host_1")

    assert "response.edges[0].serialNumber: field is missing" in str(refusal.value)


def test_a_host_row_problem_is_located_from_the_same_response_root() -> None:
    catalog = [HOST_CATALOG[0], {**HOST_CATALOG[1], "deviceCount": "200"}]
    transport = FakeTransport(json_response(catalog))

    with pytest.raises(VendorApiResponseError) as refusal:
        client_with(transport).list_hosts()

    assert "response[1].deviceCount: expected a whole number, got '200'" in str(
        refusal.value
    )


def test_a_missing_inventory_field_is_refused_with_its_location() -> None:
    row = {k: v for k, v in COMPANY_INVENTORY["devices"][1].items() if k != "edgeId"}
    transport = FakeTransport(json_response({**COMPANY_INVENTORY, "devices": [row]}))

    with pytest.raises(VendorApiResponseError) as refusal:
        client_with(transport).fetch_company_inventory()

    assert "response.devices[0].edgeId: field is missing" in str(refusal.value)


def test_a_missing_edges_array_is_refused() -> None:
    transport = FakeTransport(
        json_response({"host": "host_1", "observedAt": "2026-12-04T10:15:30Z"})
    )

    with pytest.raises(VendorApiResponseError) as refusal:
        client_with(transport).fetch_host_devices("host_1")

    assert "response.edges: field is missing" in str(refusal.value)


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
def test_no_requests_exception_reaches_a_caller(method: str, failure: Exception) -> None:
    transport = FakeTransport(error=failure)
    client = client_with(transport)

    with pytest.raises(VendorApiError):
        getattr(client, method)(*PUBLIC_CALLS[method])


def test_the_translation_law_covers_every_public_client_method() -> None:
    public = {
        name
        for name, _ in inspect.getmembers(VendorApiClient, inspect.isfunction)
        if not name.startswith("_")
    }

    assert public == set(PUBLIC_CALLS)


def test_a_transport_failure_without_its_own_type_becomes_a_vendor_api_error() -> None:
    transport = FakeTransport(error=requests.TooManyRedirects("too many redirects"))

    with pytest.raises(VendorApiError) as refusal:
        client_with(transport).list_hosts()

    assert type(refusal.value) is VendorApiError
    assert f"{BASE_URL}/vendor/hosts" in str(refusal.value)
