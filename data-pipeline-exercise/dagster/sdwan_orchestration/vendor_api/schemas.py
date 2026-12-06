"""The shapes the vendor API answers with, as type hints.

One TypedDict per record in vendor-api/src/VendorApi/Contracts.cs, with the
ASP.NET camelCase keys. Nothing here validates or converts: the client hands
`response.json()` straight on, and a caller interprets the fields it needs.

`InventoryIndex` is the one shape the API doesn't send: the inventory rows keyed
by serial number, as the `company_inventory` asset stores them. It lives here so
plain code can name it without importing Dagster.
"""

from __future__ import annotations

from typing import Literal, TypedDict

EdgeState = Literal["CONNECTED", "OFFLINE", "NEVER_ACTIVATED"]
LinkState = Literal["STABLE", "DISCONNECTED"]


class VendorHost(TypedDict):
    """One entry of `GET /vendor/hosts`."""

    host: str
    devicesPath: str
    deviceCount: int
    delayMinutes: int


class LinkRecord(TypedDict):
    """One WAN link of an edge."""

    id: int
    edgeId: int
    interface: str
    displayName: str
    ipAddress: str
    state: LinkState
    vpnState: str
    networkSide: str
    networkType: str
    lastActive: str


class EdgeRecord(TypedDict):
    """One device of a vendor host. A NEVER_ACTIVATED edge has no links."""

    id: int
    serialNumber: str
    name: str
    modelNumber: str
    edgeState: EdgeState
    edgeStateTime: str
    lastContact: str
    serviceState: str
    logicalId: str
    vendorSiteId: int
    links: list[LinkRecord]


class VendorDevicesResponse(TypedDict):
    """The body of `GET /vendor/{host}/devices`."""

    host: str
    observedAt: str
    edges: list[EdgeRecord]


class CompanyLink(TypedDict):
    """The circuit behind one interface of a company device."""

    interface: str
    circuitId: str
    carrier: str
    displayName: str


class CompanyDevice(TypedDict):
    """One company inventory row, including a `COMPANY-ONLY-*` row."""

    serialNumber: str
    edgeId: int
    companyId: str
    companyName: str
    siteId: str
    siteName: str
    city: str
    region: str
    utcOffsetHours: int
    managementStatus: str
    serviceTier: str
    links: list[CompanyLink]


class CompanyInventoryResponse(TypedDict):
    """The body of `GET /company/inventory`."""

    observedAt: str
    devices: list[CompanyDevice]


InventoryIndex = dict[str, CompanyDevice]
"""Every company inventory row, unchanged, keyed by its `serialNumber`.

Rows are not reshaped or trimmed. Every row is indexed, including the
`COMPANY-ONLY-*` rows that no vendor host reports. If the inventory repeats a
serial number, the last row wins.
"""
