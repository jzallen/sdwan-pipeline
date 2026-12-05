"""A mock vendor API, shared by every test that hands code a `vendor_api`.

The mock stands in for `VendorApiResource` and checks only the contract
between the calling code and the client: each method has the resource's
signature and returns a value of its declared return type.

A method that takes arguments answers from a map of its arguments, as a tuple,
to a scenario: a valid response, or the `VendorApiError` the real client would
raise. A test triggers a scenario by passing that scenario's arguments. A
method with no arguments has one answer.

`list_hosts` returns the hosts named in `host_names`. A test that needs the
code to meet another host, such as one that can't be reached, sets
`host_names` before calling it.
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


FETCH_HOST_DEVICES: dict[tuple[str], VendorDevicesResponse | VendorApiError] = {
    # A host that reports one inventoried serial and one with no inventory row.
    ("host_1",): {
        "host": "host_1",
        "observedAt": "2026-03-04T09:05:00Z",
        "edges": [_edge("SIM-1-00021"), _edge("SIM-1-00019")],
    },
    # A host that can't be reached.
    ("host_unreachable",): VendorApiUnreachable(
        "http://vendor-api:8080/vendor/host_unreachable/devices",
        "host 'host_unreachable'",
        "connection refused",
    ),
}
"""`fetch_host_devices` scenarios, keyed by `(host["host"],)`."""

FETCH_COMPANY_INVENTORY: CompanyInventoryResponse = {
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
        },
        {
            "serialNumber": "COMPANY-ONLY-001",
            "edgeId": 0,
            "companyId": "C-FABRIKAM",
            "companyName": "Fabrikam Retail",
            "siteId": "SITE-9007",
            "siteName": "Lisbon site 9007",
            "city": "Lisbon",
            "region": "Lisboa",
            "utcOffsetHours": 0,
            "managementStatus": "Pending install",
            "serviceTier": "Bronze",
            "links": [],
        },
    ],
}
"""The one `fetch_company_inventory` answer: a row a host reports, and a
`COMPANY-ONLY-*` row no host reports."""


class MockVendorApi:
    """`VendorApiResource`'s three methods, answering from the scenarios above."""

    def __init__(self) -> None:
        self.host_names: list[str] = ["host_1"]

    def list_hosts(self) -> list[VendorHost]:
        return [
            {
                "host": name,
                "devicesPath": f"/vendor/{name}/devices",
                "deviceCount": 0,
                "delayMinutes": 0,
            }
            for name in self.host_names
        ]

    def fetch_host_devices(self, host: VendorHost) -> VendorDevicesResponse:
        answer = FETCH_HOST_DEVICES[(host["host"],)]
        if isinstance(answer, VendorApiError):
            raise answer
        return answer

    def fetch_company_inventory(self) -> CompanyInventoryResponse:
        return FETCH_COMPANY_INVENTORY


@pytest.fixture
def vendor_api() -> MockVendorApi:
    return MockVendorApi()
