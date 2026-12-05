"""The company inventory, indexed by device serial number.

`GET /company/inventory` answers with a flat list of rows; a poller holds a
serial number and needs that row's company, site and circuits. This module
turns the list into one entry per serial number once, so a later asset looks a
device up instead of scanning the list again. Plain Python: it reads only the
shapes in `vendor_api.schemas` and needs no Dagster and no `requests`.

An entry keeps what a reader of an event needs and drops the rest: `edgeId`
names the same device the serial number already names, and a link's
`displayName` repeats its site.
"""

from __future__ import annotations

from typing import TypedDict

from sdwan_orchestration.vendor_api.schemas import (
    CompanyDevice,
    CompanyInventoryResponse,
)


class Company(TypedDict):
    """Who owns a device and where it stands, copied from the inventory row."""

    companyId: str
    companyName: str
    siteId: str
    siteName: str
    city: str
    region: str
    utcOffsetHours: int
    managementStatus: str
    serviceTier: str


class Circuit(TypedDict):
    """The circuit behind one interface of a device."""

    circuitId: str
    carrier: str


class InventoryEntry(TypedDict):
    """One indexed device: its company and its circuits by interface."""

    company: Company
    circuits: dict[str, Circuit]


InventoryIndex = dict[str, InventoryEntry]
"""Every inventory row, keyed by `serialNumber`."""


def build_inventory_index(response: CompanyInventoryResponse) -> InventoryIndex:
    """Index every row of one inventory response by its serial number.

    Every row is indexed, including a `COMPANY-ONLY-*` row that no vendor host
    reports: the check on the asset reports those, it is not this function's
    job to hide them. Should the inventory repeat a serial number, the last row
    with it wins, as with any dict built from a list.
    """
    return {device["serialNumber"]: _entry(device) for device in response["devices"]}


def _entry(device: CompanyDevice) -> InventoryEntry:
    return {
        "company": {
            "companyId": device["companyId"],
            "companyName": device["companyName"],
            "siteId": device["siteId"],
            "siteName": device["siteName"],
            "city": device["city"],
            "region": device["region"],
            "utcOffsetHours": device["utcOffsetHours"],
            "managementStatus": device["managementStatus"],
            "serviceTier": device["serviceTier"],
        },
        "circuits": {
            link["interface"]: {
                "circuitId": link["circuitId"],
                "carrier": link["carrier"],
            }
            for link in device["links"]
        },
    }
