"""A mock vendor API, shared by every test that hands code a `vendor_api`.

The mock stands in for `VendorApiResource` and checks only the contract
between the calling code and the client: each method has the resource's
signature and returns a value of its declared return type.

By default every call succeeds and the answers agree with each other: the
inventory lists only serial numbers a host reports. A test that needs a bad
outcome makes it visible in the test, in one of two ways:

- **By input.** A method that takes arguments answers from a map of its
  arguments, as a tuple, to a scenario. `("host_unreachable",)` maps to the
  `VendorApiUnreachable` the real client raises, so a test that makes the code
  fetch that host gets that failure.
- **By stub response.** Each instance holds its stub responses as attributes,
  built fresh per test. A test edits one, for example appending a
  `COMPANY-ONLY-*` row to `company_inventory_response`, before calling the code.
"""

from __future__ import annotations

import pytest

from sdwan_orchestration.vendor_api.errors import VendorApiError, VendorApiUnreachable
from sdwan_orchestration.vendor_api.schemas import (
    CompanyInventoryResponse,
    Edge,
    VendorDevicesResponse,
    VendorHost,
)


def _vendor_host(name: str) -> VendorHost:
    """The `list_hosts` entry for a host of that name."""
    return {
        "host": name,
        "devicesPath": f"/vendor/{name}/devices",
        "deviceCount": 1,
        "delayMinutes": 0,
    }


def _edge(serial_number: str) -> Edge:
    return {
        "id": 1000021,
        "serialNumber": serial_number,
        "name": "edge",
        "modelNumber": "edge610",
        "edgeState": "CONNECTED",
        "edgeStateTime": "2026-03-04T08:00:00Z",
        "lastContact": "2026-03-04T09:04:00Z",
        "serviceState": "IN_SERVICE",
        "logicalId": f"LOGICAL-{serial_number}",
        "vendorSiteId": 21,
        "links": [],
    }


class MockVendorApi:
    """`VendorApiResource`'s three methods, answering from stub responses."""

    def __init__(self) -> None:
        self.hosts_response: list[VendorHost] = [_vendor_host("host_1")]
        self.host_devices_responses: dict[
            tuple[str], VendorDevicesResponse | VendorApiError
        ] = {
            ("host_1",): {
                "host": "host_1",
                "observedAt": "2026-03-04T09:05:00Z",
                "edges": [_edge("SIM-1-00021")],
            },
            ("host_unreachable",): VendorApiUnreachable(
                "http://vendor-api:8080/vendor/host_unreachable/devices",
                "host 'host_unreachable'",
                "connection refused",
            ),
        }
        self.company_inventory_response: CompanyInventoryResponse = {
            "observedAt": "2026-03-04T09:00:00Z",
            "devices": [
                {
                    "serialNumber": "SIM-1-00021",
                    "edgeId": 1000021,
                    "companyId": "C-CONTOSO",
                    "companyName": "Contoso Logistics",
                    "siteId": "SITE-1021",
                    "siteName": "Dallas site 1021",
                    "city": "Dallas",
                    "region": "Texas",
                    "utcOffsetHours": -5,
                    "managementStatus": "Managed",
                    "serviceTier": "Silver",
                    "links": [
                        {
                            "interface": "GE1",
                            "circuitId": "CKT-SIM-1-00021-GE1",
                            "carrier": "Metro Fiber",
                            "displayName": "Dallas primary",
                        }
                    ],
                }
            ],
        }

    def list_hosts(self) -> list[VendorHost]:
        return self.hosts_response

    def fetch_host_devices(self, host: VendorHost) -> VendorDevicesResponse:
        answer = self.host_devices_responses[(host["host"],)]
        if isinstance(answer, VendorApiError):
            raise answer
        return answer

    def fetch_company_inventory(self) -> CompanyInventoryResponse:
        return self.company_inventory_response


@pytest.fixture
def vendor_api() -> MockVendorApi:
    return MockVendorApi()
