"""What the vendor API client promises its callers.

Each test states its own payloads, URLs and timeouts, so it reads on its own.
`FakeTransport` answers only the `(url, timeout)` calls a test lists, which is
how a test checks the request the client made.
"""

from __future__ import annotations

import inspect
import json
from typing import Any, Callable
from unittest.mock import Mock

import pytest
import requests

from sdwan_orchestration.vendor_api import (
    VendorApiCallFailed,
    VendorApiClient,
    VendorApiError,
    VendorApiResponseError,
    VendorApiStatusError,
    VendorApiTimeout,
    VendorApiUnreachable,
)


class FakeTransport:
    """Answers the listed `(url, timeout)` calls; any other call fails the test."""

    def __init__(
        self, answers: dict[tuple[str, float], Any], status_code: int = 200
    ) -> None:
        self._answers = answers
        self._status_code = status_code

    def __call__(self, url: str, *, timeout: float) -> Mock:
        assert (url, timeout) in self._answers, (
            f"the client asked for {url} with timeout {timeout}; "
            f"this test expects one of {list(self._answers)}"
        )
        data = self._answers[(url, timeout)]
        return Mock(
            status_code=self._status_code,
            text=json.dumps(data),
            json=Mock(return_value=data),
        )


@pytest.fixture
def fake_transport() -> Callable[..., FakeTransport]:
    """Builds a transport answering only the `(url, timeout)` calls listed."""

    def build(
        answers: dict[tuple[str, float], Any], status_code: int = 200
    ) -> FakeTransport:
        return FakeTransport(answers, status_code)

    return build


def test_list_hosts__api_returns_hosts__returns_them_unchanged(
    fake_transport: Callable[..., FakeTransport],
) -> None:
    client = VendorApiClient(
        base_url="http://vendor-api.test:8080",
        transport=fake_transport(
            {
                ("http://vendor-api.test:8080/vendor/hosts", 240.0): [
                    {
                        "host": "host_1",
                        "devicesPath": "/vendor/host_1/devices",
                        "deviceCount": 100,
                        "delayMinutes": 1,
                    }
                ]
            }
        ),
    )

    assert client.list_hosts() == [
        {
            "host": "host_1",
            "devicesPath": "/vendor/host_1/devices",
            "deviceCount": 100,
            "delayMinutes": 1,
        }
    ]


def test_list_hosts__default_timeout__requests_the_hosts_route_with_240_seconds(
    fake_transport: Callable[..., FakeTransport],
) -> None:
    client = VendorApiClient(
        base_url="http://vendor-api.test:8080",
        transport=fake_transport({("http://vendor-api.test:8080/vendor/hosts", 240.0): []}),
    )

    assert client.list_hosts() == []


def test_fetch_host_devices__host_with_one_edge__returns_the_snapshot_unchanged(
    fake_transport: Callable[..., FakeTransport],
) -> None:
    snapshot = {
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
    client = VendorApiClient(
        base_url="http://vendor-api.test:8080",
        transport=fake_transport(
            {("http://vendor-api.test:8080/vendor/host_1/devices", 240.0): snapshot}
        ),
    )

    assert client.fetch_host_devices("host_1") == snapshot


def test_fetch_host_devices__never_activated_edge__edge_has_empty_links(
    fake_transport: Callable[..., FakeTransport],
) -> None:
    client = VendorApiClient(
        base_url="http://vendor-api.test:8080",
        transport=fake_transport(
            {
                ("http://vendor-api.test:8080/vendor/host_1/devices", 240.0): {
                    "host": "host_1",
                    "observedAt": "2026-12-04T10:15:30Z",
                    "edges": [
                        {
                            "serialNumber": "SIM-1-00020",
                            "edgeState": "NEVER_ACTIVATED",
                            "edgeStateTime": "2026-09-01T00:00:00Z",
                            "links": [],
                        }
                    ],
                }
            }
        ),
    )

    assert client.fetch_host_devices("host_1")["edges"][0] == {
        "serialNumber": "SIM-1-00020",
        "edgeState": "NEVER_ACTIVATED",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "links": [],
    }


def test_fetch_host_devices__configured_timeout__requests_with_that_timeout(
    fake_transport: Callable[..., FakeTransport],
) -> None:
    client = VendorApiClient(
        base_url="http://vendor-api.test:8080",
        timeout_seconds=12.5,
        transport=fake_transport(
            {
                ("http://vendor-api.test:8080/vendor/host_1/devices", 12.5): {
                    "host": "host_1",
                    "observedAt": "2026-12-04T10:15:30Z",
                    "edges": [],
                }
            }
        ),
    )

    assert client.fetch_host_devices("host_1") == {
        "host": "host_1",
        "observedAt": "2026-12-04T10:15:30Z",
        "edges": [],
    }


def test_fetch_company_inventory__two_rows__returns_the_inventory_unchanged(
    fake_transport: Callable[..., FakeTransport],
) -> None:
    inventory = {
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
            },
            {
                "serialNumber": "COMPANY-ONLY-001",
                "edgeId": 9000001,
                "companyId": "C-DATUM",
                "companyName": "Datum Research",
                "siteId": "SITE-9001",
                "siteName": "Reykjavik site 9001",
                "city": "Reykjavik",
                "region": "Iceland",
                "utcOffsetHours": 0,
                "managementStatus": "Unmanaged",
                "serviceTier": "Silver",
                "links": [],
            },
        ],
    }
    client = VendorApiClient(
        base_url="http://vendor-api.test:8080",
        transport=fake_transport(
            {("http://vendor-api.test:8080/company/inventory", 240.0): inventory}
        ),
    )

    assert client.fetch_company_inventory() == inventory


def test_fetch_company_inventory__row_without_vendor_device__returns_that_row(
    fake_transport: Callable[..., FakeTransport],
) -> None:
    client = VendorApiClient(
        base_url="http://vendor-api.test:8080",
        transport=fake_transport(
            {
                ("http://vendor-api.test:8080/company/inventory", 240.0): {
                    "observedAt": "2026-12-04T10:15:30Z",
                    "devices": [
                        {
                            "serialNumber": "COMPANY-ONLY-001",
                            "edgeId": 9000001,
                            "companyId": "C-DATUM",
                            "companyName": "Datum Research",
                            "siteId": "SITE-9001",
                            "siteName": "Reykjavik site 9001",
                            "city": "Reykjavik",
                            "region": "Iceland",
                            "utcOffsetHours": 0,
                            "managementStatus": "Unmanaged",
                            "serviceTier": "Silver",
                            "links": [],
                        }
                    ],
                }
            }
        ),
    )

    assert client.fetch_company_inventory()["devices"][0] == {
        "serialNumber": "COMPANY-ONLY-001",
        "edgeId": 9000001,
        "companyId": "C-DATUM",
        "companyName": "Datum Research",
        "siteId": "SITE-9001",
        "siteName": "Reykjavik site 9001",
        "city": "Reykjavik",
        "region": "Iceland",
        "utcOffsetHours": 0,
        "managementStatus": "Unmanaged",
        "serviceTier": "Silver",
        "links": [],
    }


def test_fetch_host_devices__unknown_host__raises_status_error_with_the_api_message(
    fake_transport: Callable[..., FakeTransport],
) -> None:
    client = VendorApiClient(
        base_url="http://vendor-api.test:8080",
        transport=fake_transport(
            {
                ("http://vendor-api.test:8080/vendor/host_9/devices", 240.0): {
                    "error": "Unknown host 'host_9'. Call GET /vendor/hosts."
                }
            },
            status_code=404,
        ),
    )

    with pytest.raises(VendorApiStatusError) as refusal:
        client.fetch_host_devices("host_9")

    assert refusal.value == VendorApiStatusError(
        url="http://vendor-api.test:8080/vendor/host_9/devices",
        subject="host 'host_9'",
        status_code=404,
        api_message="Unknown host 'host_9'. Call GET /vendor/hosts.",
    )


def test_fetch_host_devices__unknown_host__message_names_the_host(
    fake_transport: Callable[..., FakeTransport],
) -> None:
    client = VendorApiClient(
        base_url="http://vendor-api.test:8080",
        transport=fake_transport(
            {
                ("http://vendor-api.test:8080/vendor/host_9/devices", 240.0): {
                    "error": "Unknown host 'host_9'. Call GET /vendor/hosts."
                }
            },
            status_code=404,
        ),
    )

    with pytest.raises(VendorApiStatusError) as refusal:
        client.fetch_host_devices("host_9")

    assert "host 'host_9'" in str(refusal.value)


def test_fetch_host_devices__server_error__raises_status_error_naming_the_host() -> None:
    client = VendorApiClient(
        base_url="http://vendor-api.test:8080",
        transport=Mock(
            return_value=Mock(
                status_code=500,
                text="Internal Server Error",
                json=Mock(side_effect=ValueError("not json")),
            )
        ),
    )

    with pytest.raises(VendorApiStatusError) as refusal:
        client.fetch_host_devices("host_1")

    assert refusal.value == VendorApiStatusError(
        url="http://vendor-api.test:8080/vendor/host_1/devices",
        subject="host 'host_1'",
        status_code=500,
        api_message="Internal Server Error",
    )


def test_fetch_company_inventory__server_error__raises_status_error_naming_the_route() -> None:
    client = VendorApiClient(
        base_url="http://vendor-api.test:8080",
        transport=Mock(
            return_value=Mock(
                status_code=500,
                text="Internal Server Error",
                json=Mock(side_effect=ValueError("not json")),
            )
        ),
    )

    with pytest.raises(VendorApiStatusError) as refusal:
        client.fetch_company_inventory()

    assert refusal.value == VendorApiStatusError(
        url="http://vendor-api.test:8080/company/inventory",
        subject="the company inventory",
        status_code=500,
        api_message="Internal Server Error",
    )


def test_fetch_host_devices__call_times_out__raises_timeout_error() -> None:
    client = VendorApiClient(
        base_url="http://vendor-api.test:8080",
        transport=Mock(side_effect=requests.Timeout("read timed out")),
    )

    with pytest.raises(VendorApiTimeout) as refusal:
        client.fetch_host_devices("host_3")

    assert refusal.value == VendorApiTimeout(
        url="http://vendor-api.test:8080/vendor/host_3/devices",
        subject="host 'host_3'",
        timeout_seconds=240.0,
    )


def test_fetch_host_devices__call_times_out__message_names_the_timeout_seconds() -> None:
    client = VendorApiClient(
        base_url="http://vendor-api.test:8080",
        transport=Mock(side_effect=requests.Timeout("read timed out")),
    )

    with pytest.raises(VendorApiTimeout) as refusal:
        client.fetch_host_devices("host_3")

    assert "timed out after 240 s" in str(refusal.value)


def test_list_hosts__connection_refused__raises_unreachable_error() -> None:
    client = VendorApiClient(
        base_url="http://vendor-api.test:8080",
        transport=Mock(side_effect=requests.ConnectionError("connection refused")),
    )

    with pytest.raises(VendorApiUnreachable) as refusal:
        client.list_hosts()

    assert refusal.value == VendorApiUnreachable(
        url="http://vendor-api.test:8080/vendor/hosts",
        subject="the vendor host catalog",
        cause="connection refused",
    )


def test_list_hosts__other_transport_failure__raises_call_failed_error() -> None:
    client = VendorApiClient(
        base_url="http://vendor-api.test:8080",
        transport=Mock(side_effect=requests.TooManyRedirects("too many redirects")),
    )

    with pytest.raises(VendorApiCallFailed) as refusal:
        client.list_hosts()

    assert refusal.value == VendorApiCallFailed(
        url="http://vendor-api.test:8080/vendor/hosts",
        subject="the vendor host catalog",
        cause="too many redirects",
    )


def test_list_hosts__body_is_not_json__raises_response_error() -> None:
    client = VendorApiClient(
        base_url="http://vendor-api.test:8080",
        transport=Mock(
            return_value=Mock(
                status_code=200,
                text="<html>502 bad gateway</html>",
                json=Mock(side_effect=ValueError("not json")),
            )
        ),
    )

    with pytest.raises(VendorApiResponseError) as refusal:
        client.list_hosts()

    assert refusal.value == VendorApiResponseError(
        url="http://vendor-api.test:8080/vendor/hosts",
        subject="the vendor host catalog",
        problem="the body is not JSON; it starts with <html>502 bad gateway</html>",
    )


def test_list_hosts__json_object_instead_of_array__raises_response_error(
    fake_transport: Callable[..., FakeTransport],
) -> None:
    client = VendorApiClient(
        base_url="http://vendor-api.test:8080",
        transport=fake_transport(
            {("http://vendor-api.test:8080/vendor/hosts", 240.0): {"hosts": []}}
        ),
    )

    with pytest.raises(VendorApiResponseError) as refusal:
        client.list_hosts()

    assert refusal.value == VendorApiResponseError(
        url="http://vendor-api.test:8080/vendor/hosts",
        subject="the vendor host catalog",
        problem="expected a JSON array, got dict",
    )


def test_fetch_host_devices__json_array_instead_of_object__raises_response_error(
    fake_transport: Callable[..., FakeTransport],
) -> None:
    client = VendorApiClient(
        base_url="http://vendor-api.test:8080",
        transport=fake_transport(
            {("http://vendor-api.test:8080/vendor/host_1/devices", 240.0): []}
        ),
    )

    with pytest.raises(VendorApiResponseError) as refusal:
        client.fetch_host_devices("host_1")

    assert refusal.value == VendorApiResponseError(
        url="http://vendor-api.test:8080/vendor/host_1/devices",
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
@pytest.mark.parametrize(
    "method, arguments",
    [
        ("list_hosts", ()),
        ("fetch_host_devices", ("host_1",)),
        ("fetch_company_inventory", ()),
    ],
)
def test_every_method__transport_raises__raises_a_vendor_api_error(
    method: str, arguments: tuple, failure: Exception
) -> None:
    client = VendorApiClient(
        base_url="http://vendor-api.test:8080", transport=Mock(side_effect=failure)
    )

    with pytest.raises(VendorApiError):
        getattr(client, method)(*arguments)


def test_vendor_api_client__public_methods__are_the_three_translated_calls() -> None:
    public = {
        name
        for name, _ in inspect.getmembers(VendorApiClient, inspect.isfunction)
        if not name.startswith("_")
    }

    assert public == {"list_hosts", "fetch_host_devices", "fetch_company_inventory"}
