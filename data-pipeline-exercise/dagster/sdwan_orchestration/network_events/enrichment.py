"""One `network-events` record per vendor edge, enriched from the inventory.

Plain objects over the decoded vendor JSON, so the pipeline is unit-testable
without Dagster, `requests` or `confluent_kafka`. The status rules live on
`network_events.models`; what is left here is the published shape of a reading:
`network_events.schemas`'s keys, filled once per edge and once per link.

A `NEVER_ACTIVATED` device publishes no links at all, so no consumer starts an
outage timer for a device that was never in service, and the links of an
`OFFLINE` device keep their raw `state` for audit while their `linkStatus`
becomes `UNKNOWN`, because the device is the root cause and counting its links
as failures would open several incidents for one problem.

A serial the inventory does not hold is still published, with
`inventoryMatched: false`, `company: null` and no circuit on any link
(ADR-0001): the device's health is real whether or not the company inventory
knows the device. A state no rule covers is not published at all, with no
fallback status -- `models.UndeclaredVendorState` says which device and value.
"""

from __future__ import annotations

from collections.abc import Iterator

from sdwan_orchestration.network_events.models import NetworkEdge, NetworkLink
from sdwan_orchestration.network_events.schemas import (
    SCHEMA_VERSION,
    Company,
    NetworkEventLink,
    NetworkEventRecord,
)
from sdwan_orchestration.vendor_api.schemas import (
    CompanyDevice,
    CompanyLink,
    Edge,
    InventoryIndex,
    VendorDevicesResponse,
)


class NetworkLinksBuilder:
    """The published links of one device, each with its company circuit.

    A link finds its circuit by interface in the matched inventory row. An
    unmatched device, or an interface the row does not list, leaves
    `circuitId` and `carrier` null.
    """

    def __init__(self, edge: NetworkEdge, company_device: CompanyDevice | None) -> None:
        self._edge = edge
        self._circuits: dict[str, CompanyLink] = {
            circuit["interface"]: circuit
            for circuit in (company_device["links"] if company_device else [])
        }

    def serialize(self) -> list[NetworkEventLink]:
        """One published link per link the device reports, in vendor order.

        A device that publishes no link never reads one, so its links are
        neither enriched nor checked.
        """
        if not self._edge.has_publishable_links:
            return []
        return [self._published_link(link) for link in self._edge.links()]

    def _published_link(self, link: NetworkLink) -> NetworkEventLink:
        circuit = self._circuits.get(link.interface)
        return {
            "interface": link.interface,
            "state": link.state,
            "lastActive": link.last_active,
            "linkStatus": link.link_status,
            "circuitId": None if circuit is None else circuit["circuitId"],
            "carrier": None if circuit is None else circuit["carrier"],
        }


class NetworkEventGenerator:
    """The records of one host's snapshot, drawn one edge at a time.

    `host` and `observedAt` are the snapshot's own, so `observedAt` stays the
    time the vendor read the devices rather than the time this run started, and
    `run_id` travels on every record for tracing. No edge is dropped, whatever
    its state: a consumer needs the healthy readings too, to cancel the timers
    a failure reading started.
    """

    def __init__(
        self,
        devices: VendorDevicesResponse,
        inventory: InventoryIndex,
        run_id: str,
    ) -> None:
        self._devices = devices
        self._inventory = inventory
        self._run_id = run_id

    def __len__(self) -> int:
        """How many records the snapshot yields, known before any is built.

        One per edge, since no edge is dropped, so a publisher can skip an
        empty batch or count a failed one without drawing the records into a
        list.
        """
        return len(self._devices["edges"])

    def __iter__(self) -> Iterator[NetworkEventRecord]:
        for edge_record in self._devices["edges"]:
            yield self._record(edge_record)

    def _record(self, edge_record: Edge) -> NetworkEventRecord:
        edge = NetworkEdge(edge_record)
        company_device = self._inventory.get(edge.serial_number)
        links = NetworkLinksBuilder(edge, company_device)
        return {
            "schemaVersion": SCHEMA_VERSION,
            "serialNumber": edge.serial_number,
            "host": self._devices["host"],
            "observedAt": self._devices["observedAt"],
            "edgeState": edge.state,
            "edgeStateTime": edge.state_time,
            "deviceStatus": edge.device_status,
            "links": links.serialize(),
            "inventoryMatched": company_device is not None,
            "company": self._company(company_device),
            "runId": self._run_id,
        }

    @staticmethod
    def _company(company_device: CompanyDevice | None) -> Company | None:
        if company_device is not None:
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
