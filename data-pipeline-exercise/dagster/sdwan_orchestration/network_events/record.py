"""One reading of one edge, as published on `network-events`.

The keys are the camelCase keys of ADR-0001, "Record contract on
`network-events`", in the order the contract lists them, so a publisher can
`json.dumps` a record as it is and a reader of the JSON finds the contract's
table.

A record carries two kinds of field. The raw vendor readings (`edgeState`,
`edgeStateTime`, `links[].state`, `links[].lastActive`) travel through
unchanged for audit, so they are typed with the vendor's own `EdgeState` and
`LinkState`: this pipeline publishes a state the vendor contract declares or
none at all, and `network_events.models` refuses anything else. The derived
`deviceStatus` and `linkStatus` are what a consumer opens and cancels
incidents from, and are declared here because this contract, not the vendor,
defines them.

`company` holds the nine inventory fields of the contract's `company` object
and nothing else: a consumer routes and reports on a device with them, while
the inventory's own keys (`serialNumber`, `edgeId`, a link's `displayName`)
would only repeat the record or name rows no consumer can use.
"""

from __future__ import annotations

from typing import Literal, TypedDict

from sdwan_orchestration.vendor_api.schemas import EdgeState, LinkState

SCHEMA_VERSION = 1
"""The version of this contract. Adding a field keeps it; removing a field or
changing what one means requires a new version (ADR-0001)."""

DeviceStatus = Literal["HEALTHY", "OUTAGE", "NOT_MONITORED"]
"""What the record says about the device: it is up, it is down, or it is not
something to judge (`NEVER_ACTIVATED`), so no outage timer applies."""

LinkStatus = Literal["HEALTHY", "FAILED", "UNKNOWN"]
"""What the record says about one WAN link: it is up, it has failed, or its
device is offline and speaks for it, so the link itself is not judged."""


class NetworkEventLink(TypedDict):
    """One WAN link of a published record, with its circuit when known."""

    interface: str
    state: LinkState
    lastActive: str
    linkStatus: LinkStatus
    circuitId: str | None
    carrier: str | None


class Company(TypedDict):
    """The company and site behind a matched serial number."""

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
    """One edge's full state at one poll, keyed on the topic by `serialNumber`.

    The device and its links travel together, so a consumer sees them in the
    same reading. `observedAt` is the vendor's snapshot time, which a consumer
    uses as the record's event time; `runId` is the Dagster run that published
    it, for tracing.
    """

    schemaVersion: int
    serialNumber: str
    host: str
    observedAt: str
    edgeState: EdgeState
    edgeStateTime: str
    deviceStatus: DeviceStatus
    links: list[NetworkEventLink]
    inventoryMatched: bool
    company: Company | None
    runId: str
