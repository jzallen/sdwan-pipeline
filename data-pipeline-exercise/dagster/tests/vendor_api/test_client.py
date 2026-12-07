"""What the vendor API client promises its callers.

The `transport` fixture (tests/vendor_api/conftest.py) answers only the
`(url, timeout)` calls it lists, which is how a test checks the request the
client made. A test reaches a failure through a failing base URL, or edits a
stub response in its own body.
"""

import pytest

from sdwan_orchestration.vendor_api.client import VendorApiClient
from sdwan_orchestration.vendor_api.errors import (
    VendorApiCallFailed,
    VendorApiError,
    VendorApiResponseError,
    VendorApiStatusError,
    VendorApiTimeout,
    VendorApiUnreachable,
)

from .conftest import MockTransport, json_response

HOST_1 = {
    "host": "host_1",
    "devicesPath": "/vendor/host_1/devices",
    "deviceCount": 1,
    "delayMinutes": 1,
}

EVERY_METHOD = [
    ("list_hosts", ()),
    ("fetch_host_devices", (HOST_1,)),
    ("fetch_company_inventory", ()),
]


def test_list_hosts__default_timeout__requests_hosts_route_and_returns_its_json(
    transport: MockTransport,
) -> None:
    client = VendorApiClient(base_url="http://vendor-api.test:8080", transport=transport)

    assert client.list_hosts() == [
        {
            "host": "host_1",
            "devicesPath": "/vendor/host_1/devices",
            "deviceCount": 1,
            "delayMinutes": 1,
        }
    ]


def test_fetch_host_devices__default_timeout__requests_devices_route_and_returns_its_json(
    transport: MockTransport,
) -> None:
    client = VendorApiClient(base_url="http://vendor-api.test:8080", transport=transport)

    assert client.fetch_host_devices(HOST_1) == {
        "host": "host_1",
        "observedAt": "2026-12-04T10:15:30Z",
        "edges": [
            {
                "serialNumber": "SIM-1-00021",
                "edgeState": "CONNECTED",
                "edgeStateTime": "2026-09-01T00:00:00Z",
                "links": [
                    {
                        "interface": "GE1",
                        "state": "STABLE",
                        "lastActive": "2026-12-04T10:15:30Z",
                    }
                ],
            }
        ],
    }


def test_fetch_host_devices__host_with_other_devices_path__requests_that_path(
    transport: MockTransport,
) -> None:
    transport.responses[("http://vendor-api.test:8080/v2/edges/host_1", 240.0)] = (
        json_response(
            {"host": "host_1", "observedAt": "2026-12-04T10:15:30Z", "edges": []}
        )
    )
    client = VendorApiClient(base_url="http://vendor-api.test:8080", transport=transport)

    assert client.fetch_host_devices(
        {
            "host": "host_1",
            "devicesPath": "/v2/edges/host_1",
            "deviceCount": 0,
            "delayMinutes": 1,
        }
    ) == {"host": "host_1", "observedAt": "2026-12-04T10:15:30Z", "edges": []}


def test_fetch_host_devices__configured_timeout__requests_with_that_timeout(
    transport: MockTransport,
) -> None:
    transport.responses[("http://vendor-api.test:8080/vendor/host_1/devices", 12.5)] = (
        json_response(
            {"host": "host_1", "observedAt": "2026-12-04T10:15:30Z", "edges": []}
        )
    )
    client = VendorApiClient(
        base_url="http://vendor-api.test:8080", timeout_seconds=12.5, transport=transport
    )

    assert client.fetch_host_devices(HOST_1) == {
        "host": "host_1",
        "observedAt": "2026-12-04T10:15:30Z",
        "edges": [],
    }


def test_fetch_company_inventory__default_timeout__requests_inventory_route_and_returns_its_json(
    transport: MockTransport,
) -> None:
    client = VendorApiClient(base_url="http://vendor-api.test:8080", transport=transport)

    assert client.fetch_company_inventory() == {
        "observedAt": "2026-12-04T10:15:30Z",
        "devices": [
            {
                "serialNumber": "SIM-1-00021",
                "edgeId": 1000021,
                "companyId": "C-NORTH",
                "companyName": "Northwind Clinics",
                "siteId": "SITE-1021",
                "siteName": "Chicago site 1021",
                "city": "Chicago",
                "region": "Illinois",
                "utcOffsetHours": -5,
                "managementStatus": "Managed",
                "serviceTier": "Platinum",
                "links": [
                    {
                        "interface": "GE1",
                        "circuitId": "CKT-SIM-1-00021-GE1",
                        "carrier": "Metro Fiber",
                        "displayName": "Chicago primary",
                    }
                ],
            }
        ],
    }


def test_fetch_host_devices__unknown_host__raises_status_error(
    transport: MockTransport,
) -> None:
    client = VendorApiClient(base_url="http://vendor-api.test:8080", transport=transport)

    with pytest.raises(VendorApiStatusError):
        client.fetch_host_devices(
            {
                "host": "host_9",
                "devicesPath": "/vendor/host_9/devices",
                "deviceCount": 0,
                "delayMinutes": 9,
            }
        )


@pytest.mark.parametrize("method, arguments", EVERY_METHOD)
def test_every_method__server_error__raises_status_error(
    transport: MockTransport, method: str, arguments: tuple
) -> None:
    client = VendorApiClient(base_url="http://server-error.test", transport=transport)

    with pytest.raises(VendorApiStatusError):
        getattr(client, method)(*arguments)


@pytest.mark.parametrize(
    "base_url, error",
    [
        ("http://empty-body.test", VendorApiResponseError),
        ("http://unavailable-empty.test", VendorApiStatusError),
    ],
    ids=["ok", "unavailable"],
)
def test_list_hosts__empty_body__raises_vendor_api_error(
    transport: MockTransport, base_url: str, error: type[Exception]
) -> None:
    client = VendorApiClient(base_url=base_url, transport=transport)

    with pytest.raises(error):
        client.list_hosts()


def test_fetch_host_devices__call_times_out__raises_timeout_error(
    transport: MockTransport,
) -> None:
    client = VendorApiClient(base_url="http://timeout.test", transport=transport)

    with pytest.raises(VendorApiTimeout):
        client.fetch_host_devices(HOST_1)


def test_list_hosts__connection_refused__raises_unreachable_error(
    transport: MockTransport,
) -> None:
    client = VendorApiClient(base_url="http://unreachable.test", transport=transport)

    with pytest.raises(VendorApiUnreachable):
        client.list_hosts()


def test_list_hosts__other_transport_failure__raises_call_failed_error(
    transport: MockTransport,
) -> None:
    client = VendorApiClient(base_url="http://redirect-loop.test", transport=transport)

    with pytest.raises(VendorApiCallFailed):
        client.list_hosts()


@pytest.mark.parametrize(
    "base_url", ["http://html.test", "http://xml.test"], ids=["html", "xml"]
)
def test_list_hosts__html_or_xml_body__raises_response_error(
    transport: MockTransport, base_url: str
) -> None:
    client = VendorApiClient(base_url=base_url, transport=transport)

    with pytest.raises(VendorApiResponseError):
        client.list_hosts()


def test_list_hosts__json_object_instead_of_array__raises_response_error(
    transport: MockTransport,
) -> None:
    transport.responses[("http://vendor-api.test:8080/vendor/hosts", 240.0)] = (
        json_response({"hosts": []})
    )
    client = VendorApiClient(base_url="http://vendor-api.test:8080", transport=transport)

    with pytest.raises(VendorApiResponseError):
        client.list_hosts()


def test_fetch_host_devices__json_array_instead_of_object__raises_response_error(
    transport: MockTransport,
) -> None:
    transport.responses[("http://vendor-api.test:8080/vendor/host_1/devices", 240.0)] = (
        json_response([])
    )
    client = VendorApiClient(base_url="http://vendor-api.test:8080", transport=transport)

    with pytest.raises(VendorApiResponseError):
        client.fetch_host_devices(HOST_1)


@pytest.mark.parametrize(
    "base_url",
    ["http://timeout.test", "http://unreachable.test", "http://redirect-loop.test"],
    ids=["timeout", "connection", "other"],
)
@pytest.mark.parametrize("method, arguments", EVERY_METHOD)
def test_every_method__transport_raises__raises_a_vendor_api_error(
    transport: MockTransport, method: str, arguments: tuple, base_url: str
) -> None:
    client = VendorApiClient(base_url=base_url, transport=transport)

    with pytest.raises(VendorApiError):
        getattr(client, method)(*arguments)
