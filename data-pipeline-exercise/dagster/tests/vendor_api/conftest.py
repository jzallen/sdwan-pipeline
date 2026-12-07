"""A mock HTTP transport, shared by the tests of the vendor API client and
resource.

The mock stands in for `requests.get` and checks only the contract between
the client and HTTP: it is called as `get(url, timeout=...)` and returns a
`requests.Response`, or raises the `requests` exception a real call raises.

It answers from a map of `(url, timeout)` to a scenario, a response or an
exception. A call missing from the map fails the test, which is how a test
checks the request the client made.

By default every call to `BASE_URL` with the 240 s default timeout succeeds,
and the answers agree with each other: the inventory lists only serial
numbers host_1 reports. A test that needs a bad outcome makes it visible in
the test, in one of two ways:

- **By input.** Each failure base URL answers every vendor route the same
  bad way, so a test gets that failure by building its client on that base
  URL. `http://unreachable.test` maps to `requests.ConnectionError`, for
  example. host_9 is the one unknown host: its devices route answers 404.
- **By stub response.** `responses` is built fresh per test. A test edits an
  entry, or adds one for another URL or timeout, before calling the client.
"""

import json

import pytest
import requests

BASE_URL = "http://vendor-api.test:8080"
DEFAULT_TIMEOUT = 240.0

VENDOR_ROUTES = ["/vendor/hosts", "/vendor/host_1/devices", "/company/inventory"]
"""Every route the client calls for the default host list."""


def response(
    status_code: int, body: bytes, content_type: str = "application/json"
) -> requests.Response:
    """A real `requests.Response` with that status and raw body."""
    answer = requests.Response()
    answer.status_code = status_code
    answer.headers["Content-Type"] = content_type
    answer.encoding = "utf-8"
    answer._content = body
    return answer


def json_response(data: object, status_code: int = 200) -> requests.Response:
    return response(status_code, json.dumps(data).encode())


def _failing_base_urls() -> dict[str, requests.Response | requests.RequestException]:
    """Each base URL answers every vendor route with this scenario."""
    return {
        "http://timeout.test": requests.Timeout("read timed out"),
        "http://unreachable.test": requests.ConnectionError("connection refused"),
        "http://redirect-loop.test": requests.TooManyRedirects("too many redirects"),
        "http://server-error.test": response(500, b"Internal Server Error", "text/plain"),
        "http://unavailable-empty.test": response(503, b"", "text/plain"),
        "http://empty-body.test": response(200, b"", "text/plain"),
        "http://html.test": response(
            200, b"<html><body><h1>502 Bad Gateway</h1></body></html>", "text/html"
        ),
        "http://xml.test": response(
            200,
            b'<?xml version="1.0"?><hosts><host>host_1</host></hosts>',
            "application/xml",
        ),
    }


class MockTransport:
    """`requests.get`, answering from `responses`."""

    def __init__(self) -> None:
        self.responses: dict[
            tuple[str, float], requests.Response | requests.RequestException
        ] = {
            (f"{BASE_URL}/vendor/hosts", DEFAULT_TIMEOUT): json_response(
                [
                    {
                        "host": "host_1",
                        "devicesPath": "/vendor/host_1/devices",
                        "deviceCount": 1,
                        "delayMinutes": 1,
                    }
                ]
            ),
            (f"{BASE_URL}/vendor/host_1/devices", DEFAULT_TIMEOUT): json_response(
                {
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
            ),
            (f"{BASE_URL}/company/inventory", DEFAULT_TIMEOUT): json_response(
                {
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
            ),
            (f"{BASE_URL}/vendor/host_9/devices", DEFAULT_TIMEOUT): json_response(
                {"error": "Unknown host 'host_9'. Call GET /vendor/hosts."},
                status_code=404,
            ),
        }
        for base_url, scenario in _failing_base_urls().items():
            for route in VENDOR_ROUTES:
                self.responses[(f"{base_url}{route}", DEFAULT_TIMEOUT)] = scenario

    def __call__(self, url: str, *, timeout: float) -> requests.Response:
        assert (url, timeout) in self.responses, (
            f"the client asked for {url} with timeout {timeout}; "
            "this test has no answer for that call"
        )
        answer = self.responses[(url, timeout)]
        if isinstance(answer, requests.RequestException):
            raise answer
        return answer


@pytest.fixture
def transport() -> MockTransport:
    return MockTransport()


@pytest.fixture
def requests_get(monkeypatch: pytest.MonkeyPatch, transport: MockTransport) -> MockTransport:
    """`transport`, installed as `requests.get` for code that builds its own
    client, such as `VendorApiResource`."""
    monkeypatch.setattr(requests, "get", transport)
    return transport
