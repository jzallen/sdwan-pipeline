"""What the vendor API client promises its callers.

Every case drives the client against a fake session, so no test needs the live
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
from tests.doubles import FakeSession, json_response, text_response
from tests.payloads import (
    COMPANY_INVENTORY,
    HOST_1_DEVICES,
    HOST_CATALOG,
    NEVER_ACTIVATED_EDGE,
)

BASE_URL = "http://vendor-api.test:8080"
SLOWEST_HOST_WAIT_SECONDS = 180

PUBLIC_CALLS = {
    "list_hosts": (),
    "fetch_host_devices": ("host_1",),
    "fetch_company_inventory": (),
}


def client_with(session: FakeSession) -> VendorApiClient:
    return VendorApiClient(base_url=BASE_URL, session=session)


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
    session = FakeSession(json_response(HOST_CATALOG))

    hosts = client_with(session).list_hosts()

    assert session.requested_url == f"{BASE_URL}/vendor/hosts"
    assert len(hosts) == len(HOST_CATALOG)
    assert hosts == (
        VendorHost("host_1", "/vendor/host_1/devices", 100, 1),
        VendorHost("host_2", "/vendor/host_2/devices", 200, 2),
        VendorHost("host_3", "/vendor/host_3/devices", 1000, 3),
    )


def test_fetches_a_hosts_devices_with_their_links_and_the_snapshot_time() -> None:
    session = FakeSession(json_response(HOST_1_DEVICES))

    snapshot = client_with(session).fetch_host_devices("host_1")

    assert session.requested_url == f"{BASE_URL}/vendor/host_1/devices"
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
    session = FakeSession(json_response(payload))

    snapshot = client_with(session).fetch_host_devices("host_1")

    assert len(snapshot.edges) == len(payload["edges"])
    never_activated = snapshot.edges[0]
    assert never_activated.serial_number == "SIM-1-00020"
    assert never_activated.edge_state is EdgeState.NEVER_ACTIVATED
    assert never_activated.edge_state_time == utc(2026, 9, 1)
    assert never_activated.links == ()


def test_fetches_every_inventory_row_including_a_row_with_no_vendor_device() -> None:
    session = FakeSession(json_response(COMPANY_INVENTORY))

    inventory = client_with(session).fetch_company_inventory()

    assert session.requested_url == f"{BASE_URL}/company/inventory"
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
    snapshot = client_with(FakeSession(json_response(HOST_1_DEVICES))).fetch_host_devices(
        "host_1"
    )
    inventory = client_with(
        FakeSession(json_response(COMPANY_INVENTORY))
    ).fetch_company_inventory()

    moments = [
        snapshot.observed_at,
        inventory.observed_at,
        *(edge.edge_state_time for edge in snapshot.edges),
        *(link.last_active for edge in snapshot.edges for link in edge.links),
    ]

    expected_count = 2 + len(snapshot.edges) + sum(
        len(edge.links) for edge in snapshot.edges
    )
    assert len(moments) == expected_count
    assert [moment for moment in moments if moment.utcoffset() != timedelta(0)] == []


def test_an_unknown_host_raises_an_error_naming_the_host_and_the_api_message() -> None:
    api_error = {"error": "Unknown host 'host_9'. Call GET /vendor/hosts."}
    session = FakeSession(json_response(api_error, status_code=404))

    with pytest.raises(VendorApiStatusError) as refusal:
        client_with(session).fetch_host_devices("host_9")

    message = str(refusal.value)
    assert refusal.value.status_code == 404
    assert "host_9" in message
    assert f"{BASE_URL}/vendor/host_9/devices" in message
    assert api_error["error"] in message
    assert f"curl -s {BASE_URL}/vendor/hosts" in message


def test_a_server_error_raises_an_error_naming_the_route() -> None:
    session = FakeSession(text_response("Internal Server Error", status_code=500))

    with pytest.raises(VendorApiStatusError) as refusal:
        client_with(session).fetch_company_inventory()

    message = str(refusal.value)
    assert refusal.value.status_code == 500
    assert f"{BASE_URL}/company/inventory" in message
    assert "company inventory" in message
    assert "HTTP 500" in message
    assert "docker compose logs vendor-api" in message


def test_a_timed_out_call_names_the_host_and_the_timeout_seconds() -> None:
    session = FakeSession(error=requests.Timeout("read timed out"))

    with pytest.raises(VendorApiTimeout) as refusal:
        client_with(session).fetch_host_devices("host_3")

    message = str(refusal.value)
    assert "host_3" in message
    assert "timed out after 240 s" in message
    assert session.requested_timeout == HTTP_TIMEOUT_SECONDS


def test_the_default_timeout_outlasts_the_slowest_host() -> None:
    assert HTTP_TIMEOUT_SECONDS == 240.0
    session = FakeSession(json_response({**HOST_1_DEVICES, "host": "host_3"}))

    client_with(session).fetch_host_devices("host_3")

    assert session.requested_timeout >= SLOWEST_HOST_WAIT_SECONDS


def test_a_configured_timeout_reaches_requests() -> None:
    session = FakeSession(json_response(HOST_CATALOG))

    VendorApiClient(base_url=BASE_URL, timeout_seconds=12.5, session=session).list_hosts()

    assert session.requested_timeout == 12.5


def test_a_refused_connection_names_the_base_url_and_how_to_start_the_api() -> None:
    session = FakeSession(error=requests.ConnectionError("connection refused"))

    with pytest.raises(VendorApiUnreachable) as refusal:
        client_with(session).list_hosts()

    message = str(refusal.value)
    assert f"{BASE_URL}/vendor/hosts" in message
    assert "docker compose up -d vendor-api" in message
    assert "VENDOR_API_BASE" in message


def test_a_body_that_is_not_json_is_refused_with_the_route_and_the_body_start() -> None:
    session = FakeSession(text_response("<html>502 bad gateway</html>"))

    with pytest.raises(VendorApiResponseError) as refusal:
        client_with(session).list_hosts()

    message = str(refusal.value)
    assert f"{BASE_URL}/vendor/hosts" in message
    assert "502 bad gateway" in message
    assert "VENDOR_API_BASE" in message


def test_a_host_catalog_that_is_not_an_array_is_refused() -> None:
    session = FakeSession(json_response({"hosts": []}))

    with pytest.raises(VendorApiResponseError) as refusal:
        client_with(session).list_hosts()

    assert "expected a JSON array" in str(refusal.value)


def test_unexpected_fields_are_refused_with_every_problem_and_its_location() -> None:
    payload = {
        "host": "host_1",
        "observedAt": "2026-12-04 10:15:30",
        "edges": [
            {
                "serialNumber": "SIM-1-00001",
                "edgeState": "SLEEPING",
                "edgeStateTime": "2026-09-01T00:00:00Z",
                "links": [],
            },
            {
                "edgeState": "OFFLINE",
                "edgeStateTime": "2026-09-01T00:00:00Z",
                "links": [
                    {"interface": "GE1", "state": "FLAPPING", "lastActive": "2026-09-01T00:00:00Z"}
                ],
            },
        ],
    }
    session = FakeSession(json_response(payload))

    with pytest.raises(VendorApiResponseError) as refusal:
        client_with(session).fetch_host_devices("host_1")

    message = str(refusal.value)
    assert "3 field problem(s)" in message
    assert "response.observedAt: expected a UTC timestamp like" in message
    assert "edges[0].edgeState: expected one of CONNECTED, OFFLINE, NEVER_ACTIVATED" in message
    assert "edges[1].serialNumber: field is missing" in message
    assert "edges[1].links[0].state: expected one of STABLE, DISCONNECTED" in message
    assert "parsing.py" in message


def test_a_missing_edges_array_is_refused() -> None:
    session = FakeSession(
        json_response({"host": "host_1", "observedAt": "2026-12-04T10:15:30Z"})
    )

    with pytest.raises(VendorApiResponseError) as refusal:
        client_with(session).fetch_host_devices("host_1")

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
    session = FakeSession(error=failure)
    client = client_with(session)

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
    session = FakeSession(error=requests.TooManyRedirects("too many redirects"))

    with pytest.raises(VendorApiError) as refusal:
        client_with(session).list_hosts()

    assert type(refusal.value) is VendorApiError
    assert f"{BASE_URL}/vendor/hosts" in str(refusal.value)
