"""Typed vendor and company snapshots.

Plain frozen dataclasses: no Dagster, no HTTP and no JSON knowledge. The wire
mapping lives in `parsing`, so a vendor field rename touches one module.

Edge fields are limited to what the `network-events` record contract in
docs/adr/0001-dagster-polling-enrichment-publishing.md reads; inventory rows
carry the columns PALM-23 asks for, including each circuit's `display_name`.
The vendor sends more (edge name, model number, ip address, vpn state, ...);
add a field here when a consumer needs it.
"""

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum


class EdgeState(StrEnum):
    """State of a device as the vendor reports it."""

    CONNECTED = "CONNECTED"
    OFFLINE = "OFFLINE"
    NEVER_ACTIVATED = "NEVER_ACTIVATED"


class LinkState(StrEnum):
    """State of one link of a device as the vendor reports it."""

    STABLE = "STABLE"
    DISCONNECTED = "DISCONNECTED"


@dataclass(frozen=True)
class VendorHost:
    """One pollable vendor host from the host catalog."""

    host: str
    devices_path: str
    device_count: int
    delay_minutes: int


@dataclass(frozen=True)
class EdgeLink:
    """One WAN link of a device, as seen by the vendor."""

    interface: str
    state: LinkState
    last_active: datetime


@dataclass(frozen=True)
class Edge:
    """One device of a vendor host. A NEVER_ACTIVATED device has no links."""

    serial_number: str
    edge_state: EdgeState
    edge_state_time: datetime
    links: tuple[EdgeLink, ...]


@dataclass(frozen=True)
class EdgeSnapshot:
    """Every device of one vendor host, as of `observed_at` (aware UTC)."""

    host: str
    observed_at: datetime
    edges: tuple[Edge, ...]


@dataclass(frozen=True)
class CompanyLink:
    """The circuit behind one interface of a company device."""

    interface: str
    circuit_id: str
    carrier: str
    display_name: str


@dataclass(frozen=True)
class CompanyDevice:
    """One company inventory row, including a row with no vendor device."""

    serial_number: str
    edge_id: int
    company_id: str
    company_name: str
    site_id: str
    site_name: str
    city: str
    region: str
    utc_offset_hours: int
    management_status: str
    service_tier: str
    links: tuple[CompanyLink, ...]


@dataclass(frozen=True)
class CompanyInventory:
    """Every company inventory row, as of `observed_at` (aware UTC)."""

    observed_at: datetime
    devices: tuple[CompanyDevice, ...]
