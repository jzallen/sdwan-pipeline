"""Business models of a device and a link for the network-events projection.

A vendor response is untyped JSON the client hands on as it is.
`NetworkEdge` and `NetworkLink` each wrap one vendor `Edge` or `Link` as the
`network-events` record sees it, so the ADR-0001 status rules are asked of a
device and of a link instead of read out of a dict, and each reading is
checked once, where it is wrapped.

`DEVICE_STATUS` and `LINK_STATUS` are the rules. Their keys are the states the
vendor contract declares, so a state missing from a table is a state no rule
covers: publishing it under a guessed status would hand a consumer a derived
status this contract never defined, and the wrapping raises
`UndeclaredVendorState` instead. There is no fallback entry.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator

from sdwan_orchestration.network_events.schemas import DeviceStatus, LinkStatus
from sdwan_orchestration.vendor_api.schemas import (
    Edge,
    EdgeState,
    Link,
    LinkState,
)

DEVICE_STATUS: dict[EdgeState, DeviceStatus] = {
    "CONNECTED": "HEALTHY",
    "OFFLINE": "OUTAGE",
    "NEVER_ACTIVATED": "NOT_MONITORED",
}
"""What each declared `edgeState` says about the device (ADR-0001)."""

LINK_STATUS: dict[LinkState, LinkStatus] = {
    "STABLE": "HEALTHY",
    "DISCONNECTED": "FAILED",
}
"""What each declared `state` says about the link of a connected device."""

OFFLINE_LINK_STATUS: LinkStatus = "UNKNOWN"
"""What a link of an offline device derives, whatever the link itself says.

The device outage is the root cause, so counting its links as failures would
open several incidents for one problem.
"""


class UndeclaredVendorState(ValueError):
    """A vendor reading outside the states the vendor contract declares."""

    def __init__(
        self,
        field: str,
        serial_number: str,
        state: str,
        declared: Iterable[str],
    ) -> None:
        super().__init__(
            f"Device {serial_number} reports {field} {state!r}, which no "
            f"ADR-0001 status rule covers (rules exist for: "
            f"{', '.join(declared)}), so this reading is not published rather "
            f"than published with a guessed status. Declare {state!r} in "
            f"vendor_api.schemas if it is missing there, and give it a rule in "
            f"network_events.models, or ask the vendor why {field} is "
            f"{state!r}."
        )


class NetworkLink:
    """One WAN link of a device, with the status its device's state gives it.

    The device's state is given at construction, by the device, so a link can
    only ever be asked for its status under the device it belongs to.
    """

    def __init__(
        self, record: Link, serial_number: str, device_state: EdgeState
    ) -> None:
        if record["state"] not in LINK_STATUS:
            raise UndeclaredVendorState(
                "links[].state", serial_number, record["state"], LINK_STATUS
            )
        self._record = record
        self._device_state = device_state

    @property
    def interface(self) -> str:
        return self._record["interface"]

    @property
    def state(self) -> LinkState:
        return self._record["state"]

    @property
    def last_active(self) -> str:
        return self._record["lastActive"]

    @property
    def link_status(self) -> LinkStatus:
        """What the record says about this link. An offline device speaks for
        its links; a connected one lets each link speak for itself."""
        if self._device_state == "OFFLINE":
            return OFFLINE_LINK_STATUS
        return LINK_STATUS[self._record["state"]]


class NetworkEdge:
    """One device of a vendor host, with the status its state gives it."""

    def __init__(self, record: Edge) -> None:
        if record["edgeState"] not in DEVICE_STATUS:
            raise UndeclaredVendorState(
                "edgeState",
                record["serialNumber"],
                record["edgeState"],
                DEVICE_STATUS,
            )
        self._record = record

    @property
    def serial_number(self) -> str:
        return self._record["serialNumber"]

    @property
    def state(self) -> EdgeState:
        return self._record["edgeState"]

    @property
    def state_time(self) -> str:
        return self._record["edgeStateTime"]

    @property
    def device_status(self) -> DeviceStatus:
        return DEVICE_STATUS[self._record["edgeState"]]

    @property
    def has_publishable_links(self) -> bool:
        """Whether this device's links are published at all. A never-activated
        device publishes none, so no consumer starts an outage timer for a
        device that was never in service."""
        return self._record["edgeState"] != "NEVER_ACTIVATED"

    def links(self) -> Iterator[NetworkLink]:
        """This device's links, wrapped and checked as they are drawn.

        One pass, consumed by whoever publishes them, so each link is checked
        exactly once. A device that publishes no link draws none, and an
        undeclared state on a link nobody reads refuses nothing.
        """
        for record in self._record["links"]:
            yield NetworkLink(record, self.serial_number, self.state)
