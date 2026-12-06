"""The ADR-0001 status rules: a vendor snapshot in, published records out.

Pure functions over the decoded vendor JSON, as ADR-0001 asks for, so the
rules are unit-testable on their own: nothing here imports Dagster, `requests`
or `confluent_kafka`. The shapes going in are the ones the vendor client
already declares in `vendor_api.schemas`, the shapes coming out are the ones
`network_events.record` declares, and this module declares neither.

There is one rule per `edgeState`, and each is a decision of ADR-0001:

- `CONNECTED` is `HEALTHY`, and its links speak for themselves: a `STABLE`
  link is `HEALTHY`, a `DISCONNECTED` one `FAILED`.
- `OFFLINE` is `OUTAGE`, and the device is the root cause, so each link keeps
  its raw `state` for audit but derives `linkStatus: UNKNOWN`, never `FAILED`.
  Counting an offline device's links as failures would open several incidents
  for one problem.
- `NEVER_ACTIVATED` is `NOT_MONITORED` with an empty `links` list, even when
  the vendor sent links, so no consumer starts an outage timer for a device
  that was never in service.

There is no fourth rule and no fallback. `EdgeState` and `LinkState` are the
states the vendor contract declares, and a reading outside them has no rule:
publishing it under a guessed `deviceStatus` would hand a consumer a derived
status this contract never defined. Every state of an edge and of each of its
links is read before the edge's record is built, so such a reading raises
`UndeclaredVendorState`, naming the device and the value, and the host's
snapshot is not published. That holds for a link of an `OFFLINE` or
`NEVER_ACTIVATED` device too, whose `linkStatus` these rules do not take from
the link: the vendor contract is broken either way, and the fix is the same.

The rules below are matched state by state over those two `Literal`s, so the
states this module judges are the client's, never a second list beside them.
The closing `assert_never` of each match is not a fallback: it is the half of
that message's remedy a reader could forget. A state added to `EdgeState` or
`LinkState` without a rule here fails loudly on the first device that reports
it, rather than publishing a record whose derived status is missing.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import assert_never, cast, get_args

from sdwan_orchestration.network_events.record import (
    SCHEMA_VERSION,
    Company,
    DeviceStatus,
    LinkStatus,
    NetworkEventLink,
    NetworkEventRecord,
)
from sdwan_orchestration.vendor_api.schemas import (
    CompanyDevice,
    CompanyLink,
    Edge,
    EdgeState,
    InventoryIndex,
    Link,
    LinkState,
    VendorDevicesResponse,
)


class UndeclaredVendorState(ValueError):
    """A vendor reading outside the states the vendor contract declares."""

    def __init__(
        self,
        field: str,
        serial_number: str,
        state: object,
        declared: tuple[str, ...],
    ) -> None:
        super().__init__(
            f"Device {serial_number} reports {field} {state!r}, which is not a "
            f"state vendor_api.schemas declares: {', '.join(declared)}. No "
            f"ADR-0001 status rule covers it, so the host's snapshot is not "
            f"published rather than published with a guessed status. Add "
            f"{state!r} to that Literal and give it a rule in "
            f"network_events.enrichment, or ask the vendor why {field} is "
            f"{state!r}."
        )
        self.field = field
        self.serial_number = serial_number
        self.state = state


def enrich(
    devices: VendorDevicesResponse,
    inventory: InventoryIndex,
    run_id: str,
) -> list[NetworkEventRecord]:
    """One published record per edge of one host's snapshot, in vendor order.

    `host` and `observedAt` come from the snapshot, so `observedAt` stays the
    time the vendor read the devices rather than the time this run started, and
    `run_id` travels on every record for tracing. No edge is dropped, whatever
    its state: a consumer needs the healthy readings too, to cancel the timers
    a failure reading started.

    `inventory` is the stored `company_inventory` index, read as it is and never
    fetched or rebuilt here. A serial it does not hold is still published, with
    `inventoryMatched: false`, `company: null` and no circuit on any link
    (ADR-0001), because the device's health is real whether or not the company
    inventory knows the device.

    Raises:
        UndeclaredVendorState: an edge or a link reports a state the vendor
            contract does not declare, so no status rule covers the snapshot.
    """
    host = devices["host"]
    observed_at = devices["observedAt"]
    return [
        _record(
            edge,
            host=host,
            observed_at=observed_at,
            company_device=inventory.get(edge["serialNumber"]),
            run_id=run_id,
        )
        for edge in devices["edges"]
    ]


def _record(
    edge: Edge,
    *,
    host: str,
    observed_at: str,
    company_device: CompanyDevice | None,
    run_id: str,
) -> NetworkEventRecord:
    serial_number = edge["serialNumber"]
    edge_state = _declared_edge_state(serial_number, edge["edgeState"])
    link_states = [
        _declared_link_state(serial_number, link["state"]) for link in edge["links"]
    ]
    return {
        "schemaVersion": SCHEMA_VERSION,
        "serialNumber": serial_number,
        "host": host,
        "observedAt": observed_at,
        "edgeState": edge_state,
        "edgeStateTime": edge["edgeStateTime"],
        "deviceStatus": _device_status(edge_state),
        "links": _links(
            edge_state,
            edge["links"],
            link_states,
            _circuits_by_interface(company_device),
        ),
        "inventoryMatched": company_device is not None,
        "company": _company(company_device),
        "runId": run_id,
    }


def _declared_edge_state(serial_number: str, state: object) -> EdgeState:
    """`state` as a state the rules below cover, or no record for this device."""
    if state not in get_args(EdgeState):
        raise UndeclaredVendorState(
            "edgeState", serial_number, state, get_args(EdgeState)
        )
    return cast(EdgeState, state)


def _declared_link_state(serial_number: str, state: object) -> LinkState:
    """`state` as a state the rules below cover, or no record for this device."""
    if state not in get_args(LinkState):
        raise UndeclaredVendorState(
            "links[].state", serial_number, state, get_args(LinkState)
        )
    return cast(LinkState, state)


def _device_status(edge_state: EdgeState) -> DeviceStatus:
    """What the record says about a device in `edge_state` (ADR-0001)."""
    match edge_state:
        case "CONNECTED":
            return "HEALTHY"
        case "OFFLINE":
            return "OUTAGE"
        case "NEVER_ACTIVATED":
            return "NOT_MONITORED"
        case _:
            assert_never(edge_state)


def _links(
    edge_state: EdgeState,
    links: list[Link],
    link_states: list[LinkState],
    circuits: Mapping[str, CompanyLink],
) -> list[NetworkEventLink]:
    """The record's links: one per vendor link, with its device's rule applied.

    `link_states` are the already-read states of `links`, in the same order.
    """
    match edge_state:
        case "NEVER_ACTIVATED":
            return []
        case "CONNECTED":
            return [
                _link(link, link_state, _connected_link_status(link_state), circuits)
                for link, link_state in zip(links, link_states, strict=True)
            ]
        case "OFFLINE":
            return [
                _link(link, link_state, "UNKNOWN", circuits)
                for link, link_state in zip(links, link_states, strict=True)
            ]
        case _:
            assert_never(edge_state)


def _connected_link_status(link_state: LinkState) -> LinkStatus:
    """What a connected device's link in `link_state` says about itself."""
    match link_state:
        case "STABLE":
            return "HEALTHY"
        case "DISCONNECTED":
            return "FAILED"
        case _:
            assert_never(link_state)


def _link(
    link: Link,
    link_state: LinkState,
    link_status: LinkStatus,
    circuits: Mapping[str, CompanyLink],
) -> NetworkEventLink:
    circuit = circuits.get(link["interface"])
    return {
        "interface": link["interface"],
        "state": link_state,
        "lastActive": link["lastActive"],
        "linkStatus": link_status,
        "circuitId": None if circuit is None else circuit["circuitId"],
        "carrier": None if circuit is None else circuit["carrier"],
    }


def _circuits_by_interface(
    company_device: CompanyDevice | None,
) -> Mapping[str, CompanyLink]:
    """The matched row's links by interface, which is how a vendor link finds
    its circuit. An unmatched device, or an interface the row does not list,
    leaves `circuitId` and `carrier` null."""
    if company_device is None:
        return {}
    return {circuit["interface"]: circuit for circuit in company_device["links"]}


def _company(company_device: CompanyDevice | None) -> Company | None:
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


__all__ = ["UndeclaredVendorState", "enrich"]
