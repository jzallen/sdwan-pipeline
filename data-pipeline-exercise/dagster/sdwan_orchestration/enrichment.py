"""One `network-events` record per vendor edge, and the status rules behind it.

Pure functions over plain dicts, as ADR-0001 asks for: nothing here imports
Dagster, `requests` or `confluent_kafka`, so the rules are unit-testable on
their own. The vendor and company shapes are imported under `TYPE_CHECKING`
only, because importing `sdwan_orchestration.vendor_api.schemas` at runtime
would run that package's `__init__`, which does pull in Dagster and `requests`.

The output keys are the camelCase keys of ADR-0001, "Record contract on
`network-events`", so a publisher can `json.dumps` a record as it is. Raw
vendor readings (`edgeState`, `edgeStateTime`, `links[].state`,
`links[].lastActive`) are carried through unchanged for audit; the derived
`deviceStatus` and `linkStatus` are what a consumer opens incidents from.

Two ADR-0001 decisions are encoded here:

- a `NEVER_ACTIVATED` edge is published with `deviceStatus: NOT_MONITORED` and
  an empty `links` list even when the vendor sent links, so no consumer starts
  an outage timer for a device that was never in service;
- while an edge is `OFFLINE` the device is the root cause, so every link keeps
  its raw `state` but derives `linkStatus: UNKNOWN`, never `FAILED`.

Unexpected states never raise. `EdgeState` and `LinkState` are type hints over
untyped JSON, so the vendor can answer with a value this module has never seen,
and dropping the device would hide a real reading. The fallback is:

- an unexpected `edgeState` gives `deviceStatus: NOT_MONITORED` -- the state
  cannot be judged, so a consumer starts no outage timer for it -- and its
  links are kept, each with `linkStatus: UNKNOWN`;
- an unexpected `links[].state` on a `CONNECTED` edge gives
  `linkStatus: UNKNOWN`.

In both cases the raw value still travels in `edgeState` or `links[].state`,
so an operator can see what the vendor actually said.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal, TypedDict

if TYPE_CHECKING:
    from collections.abc import Mapping

    from sdwan_orchestration.vendor_api.schemas import (
        CompanyDevice,
        CompanyInventoryResponse,
        CompanyLink,
        Edge,
        Link,
        VendorDevicesResponse,
    )

SCHEMA_VERSION = 1
"""Bumped only when a field is removed or changes meaning (ADR-0001)."""

DeviceStatus = Literal["HEALTHY", "OUTAGE", "NOT_MONITORED"]
LinkStatus = Literal["HEALTHY", "FAILED", "UNKNOWN"]

CONNECTED = "CONNECTED"
NEVER_ACTIVATED = "NEVER_ACTIVATED"

_DEVICE_STATUS_BY_EDGE_STATE: dict[str, DeviceStatus] = {
    CONNECTED: "HEALTHY",
    "OFFLINE": "OUTAGE",
    NEVER_ACTIVATED: "NOT_MONITORED",
}
_LINK_STATUS_BY_LINK_STATE: dict[str, LinkStatus] = {
    "STABLE": "HEALTHY",
    "DISCONNECTED": "FAILED",
}

UNJUDGED_DEVICE_STATUS: DeviceStatus = "NOT_MONITORED"
"""What an `edgeState` this module cannot judge derives to."""

UNJUDGED_LINK_STATUS: LinkStatus = "UNKNOWN"
"""What a link derives to while its device's state says nothing about it."""


class RecordLink(TypedDict):
    """One WAN link inside a published record."""

    interface: str
    state: str
    lastActive: str
    linkStatus: LinkStatus
    circuitId: str | None
    carrier: str | None


class CompanyDetails(TypedDict):
    """The company inventory row behind a matched serial."""

    companyId: str
    companyName: str
    siteId: str
    siteName: str
    city: str
    region: str
    utcOffsetHours: int
    managementStatus: str
    serviceTier: str


class NetworkEventRecord(TypedDict):
    """One reading of one edge, as published on `network-events`."""

    schemaVersion: int
    serialNumber: str
    host: str
    observedAt: str
    edgeState: str
    edgeStateTime: str
    deviceStatus: DeviceStatus
    links: list[RecordLink]
    inventoryMatched: bool
    company: CompanyDetails | None
    runId: str


def device_status(edge_state: str) -> DeviceStatus:
    """What `edge_state` says about the device: `CONNECTED` is HEALTHY,
    `OFFLINE` is OUTAGE, `NEVER_ACTIVATED` and anything unexpected are
    NOT_MONITORED."""
    return _DEVICE_STATUS_BY_EDGE_STATE.get(edge_state, UNJUDGED_DEVICE_STATUS)


def link_status(edge_state: str, link_state: str) -> LinkStatus:
    """What `link_state` says about the link, which is nothing unless the
    device is `CONNECTED`: then `STABLE` is HEALTHY and `DISCONNECTED` is
    FAILED. Every other combination is UNKNOWN."""
    if edge_state != CONNECTED:
        return UNJUDGED_LINK_STATUS
    return _LINK_STATUS_BY_LINK_STATE.get(link_state, UNJUDGED_LINK_STATUS)


def index_inventory(inventory: CompanyInventoryResponse) -> Mapping[str, CompanyDevice]:
    """The inventory rows by serial number, ready for `enrich_edge`.

    Every row is kept, including a `COMPANY-ONLY-*` row: a row only ever
    answers a lookup, and no record is made from it, because enrichment walks
    the vendor's edges. A repeated serial keeps the last row.
    """
    return {device["serialNumber"]: device for device in inventory["devices"]}


def enrich_edge(
    edge: Edge,
    *,
    host: str,
    observed_at: str,
    inventory_by_serial: Mapping[str, CompanyDevice],
    run_id: str,
) -> NetworkEventRecord:
    """One published record for one edge of `host`, observed at `observed_at`.

    A serial with no inventory row is still published, with
    `inventoryMatched: false`, `company: null` and no `circuitId` or `carrier`
    on any link (ADR-0001): its health is real whether or not the company
    knows the device.
    """
    company_device = inventory_by_serial.get(edge["serialNumber"])
    edge_state = edge["edgeState"]
    return {
        "schemaVersion": SCHEMA_VERSION,
        "serialNumber": edge["serialNumber"],
        "host": host,
        "observedAt": observed_at,
        "edgeState": edge_state,
        "edgeStateTime": edge["edgeStateTime"],
        "deviceStatus": device_status(edge_state),
        "links": _record_links(edge, company_device),
        "inventoryMatched": company_device is not None,
        "company": _company_details(company_device),
        "runId": run_id,
    }


def enrich_devices(
    devices: VendorDevicesResponse,
    *,
    inventory_by_serial: Mapping[str, CompanyDevice],
    run_id: str,
) -> list[NetworkEventRecord]:
    """One record per edge of one host's snapshot, in the vendor's order.

    No edge is dropped, whatever its state. `host` and `observedAt` are the
    snapshot's own, so `observedAt` is when the vendor read the devices, not
    when the run started, and `run_id` travels on every record for tracing.
    """
    host = devices["host"]
    observed_at = devices["observedAt"]
    return [
        enrich_edge(
            edge,
            host=host,
            observed_at=observed_at,
            inventory_by_serial=inventory_by_serial,
            run_id=run_id,
        )
        for edge in devices["edges"]
    ]


def _record_links(edge: Edge, company_device: CompanyDevice | None) -> list[RecordLink]:
    edge_state = edge["edgeState"]
    if edge_state == NEVER_ACTIVATED:
        return []
    circuits = _circuits_by_interface(company_device)
    return [
        _record_link(link, edge_state, circuits.get(link["interface"]))
        for link in edge["links"]
    ]


def _record_link(link: Link, edge_state: str, circuit: CompanyLink | None) -> RecordLink:
    return {
        "interface": link["interface"],
        "state": link["state"],
        "lastActive": link["lastActive"],
        "linkStatus": link_status(edge_state, link["state"]),
        "circuitId": circuit["circuitId"] if circuit is not None else None,
        "carrier": circuit["carrier"] if circuit is not None else None,
    }


def _circuits_by_interface(
    company_device: CompanyDevice | None,
) -> Mapping[str, CompanyLink]:
    if company_device is None:
        return {}
    return {circuit["interface"]: circuit for circuit in company_device["links"]}


def _company_details(company_device: CompanyDevice | None) -> CompanyDetails | None:
    if company_device is None:
        return None
    return {
        "companyId": company_device["companyId"],
        "companyName": company_device["companyName"],
        "siteId": company_device["siteId"],
        "siteName": company_device["siteName"],
        "city": company_device["city"],
        "region": company_device["region"],
        "utcOffsetHours": company_device["utcOffsetHours"],
        "managementStatus": company_device["managementStatus"],
        "serviceTier": company_device["serviceTier"],
    }


__all__ = [
    "CONNECTED",
    "NEVER_ACTIVATED",
    "SCHEMA_VERSION",
    "UNJUDGED_DEVICE_STATUS",
    "UNJUDGED_LINK_STATUS",
    "CompanyDetails",
    "DeviceStatus",
    "LinkStatus",
    "NetworkEventRecord",
    "RecordLink",
    "device_status",
    "enrich_devices",
    "enrich_edge",
    "index_inventory",
    "link_status",
]
