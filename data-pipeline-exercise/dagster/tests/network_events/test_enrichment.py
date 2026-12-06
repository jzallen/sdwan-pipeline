"""What `NetworkEventGenerator` publishes for one host's snapshot.

The generator is the only subject here: the device and link models behind it are
reached through it, as a publisher reaches them.

One fixture per device holds a full vendor edge, as the simulator really
answers it, and the `devices` fixture is the `host_1` snapshot of all five, in
vendor order. `inventory` holds the company rows behind them. Each test then
narrows its copy to the one edge and the one row its condition needs, and names
them after that condition, so the input that produces the asserted record is
visible beside it: a single draw from the generator is the record under test.

The vendor payloads carry the fields ADR-0001 does not publish, so a field that
should have been dropped fails a test by appearing. No test runs without an
inventory, because a record is only valid once the inventory has been
consulted. The property tests draw only states the vendor contract declares,
taken from the client's own `EdgeState` and `LinkState`, and check what must
hold for every snapshot of them.
"""

from __future__ import annotations

from typing import cast, get_args

import pytest
from hypothesis import given
from hypothesis import strategies as st

from sdwan_orchestration.network_events.enrichment import NetworkEventGenerator
from sdwan_orchestration.network_events.models import UndeclaredVendorState
from sdwan_orchestration.vendor_api.schemas import (
    CompanyDevice,
    Edge,
    EdgeState,
    InventoryIndex,
    Link,
    LinkState,
    VendorDevicesResponse,
)

DEVICE_STATUSES = {"HEALTHY", "OUTAGE", "NOT_MONITORED"}
"""Every `deviceStatus` the record contract declares."""


@pytest.fixture
def offline_edge() -> Edge:
    """`SIM-1-00001`, offline, reporting one disconnected and one stable link."""
    return {
        "id": 1000001,
        "serialNumber": "SIM-1-00001",
        "name": "edge-SIM-1-00001",
        "modelNumber": "edge610",
        "edgeState": "OFFLINE",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "lastContact": "2026-09-01T00:00:00Z",
        "serviceState": "IN_SERVICE",
        "logicalId": "00000000-0000-4000-8000-0000000f4241",
        "vendorSiteId": 5101,
        "links": [
            {
                "id": 10000011,
                "edgeId": 1000001,
                "interface": "GE1",
                "displayName": "SIM-1-00001 GE1",
                "ipAddress": "10.1.1.1",
                "state": "DISCONNECTED",
                "vpnState": "STABLE",
                "networkSide": "WAN",
                "networkType": "ETHERNET",
                "lastActive": "2026-09-01T00:00:00Z",
            },
            {
                "id": 10000012,
                "edgeId": 1000001,
                "interface": "GE2",
                "displayName": "SIM-1-00001 GE2",
                "ipAddress": "10.1.1.2",
                "state": "STABLE",
                "vpnState": "STABLE",
                "networkSide": "WAN",
                "networkType": "ETHERNET",
                "lastActive": "2026-12-05T00:03:00Z",
            },
        ],
    }


@pytest.fixture
def disconnected_link_edge() -> Edge:
    """`SIM-1-00016`, connected, with GE1 stuck disconnected and GE2 stable."""
    return {
        "id": 1000016,
        "serialNumber": "SIM-1-00016",
        "name": "edge-SIM-1-00016",
        "modelNumber": "edge680",
        "edgeState": "CONNECTED",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "lastContact": "2026-12-05T00:03:00Z",
        "serviceState": "IN_SERVICE",
        "logicalId": "00000000-0000-4000-8000-0000000f4250",
        "vendorSiteId": 5116,
        "links": [
            {
                "id": 10000161,
                "edgeId": 1000016,
                "interface": "GE1",
                "displayName": "SIM-1-00016 GE1",
                "ipAddress": "10.1.16.1",
                "state": "DISCONNECTED",
                "vpnState": "STABLE",
                "networkSide": "WAN",
                "networkType": "ETHERNET",
                "lastActive": "2026-09-01T00:00:00Z",
            },
            {
                "id": 10000162,
                "edgeId": 1000016,
                "interface": "GE2",
                "displayName": "SIM-1-00016 GE2",
                "ipAddress": "10.1.16.2",
                "state": "STABLE",
                "vpnState": "STABLE",
                "networkSide": "WAN",
                "networkType": "ETHERNET",
                "lastActive": "2026-12-05T00:03:00Z",
            },
        ],
    }


@pytest.fixture
def unmatched_edge() -> Edge:
    """`SIM-1-00019`, connected and stable, the one index no company row covers."""
    return {
        "id": 1000019,
        "serialNumber": "SIM-1-00019",
        "name": "edge-SIM-1-00019",
        "modelNumber": "edge710",
        "edgeState": "CONNECTED",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "lastContact": "2026-12-05T00:03:00Z",
        "serviceState": "IN_SERVICE",
        "logicalId": "00000000-0000-4000-8000-0000000f4253",
        "vendorSiteId": 5119,
        "links": [
            {
                "id": 10000191,
                "edgeId": 1000019,
                "interface": "GE1",
                "displayName": "SIM-1-00019 GE1",
                "ipAddress": "10.1.19.1",
                "state": "STABLE",
                "vpnState": "STABLE",
                "networkSide": "WAN",
                "networkType": "ETHERNET",
                "lastActive": "2026-12-05T00:03:00Z",
            },
            {
                "id": 10000192,
                "edgeId": 1000019,
                "interface": "GE2",
                "displayName": "SIM-1-00019 GE2",
                "ipAddress": "10.1.19.2",
                "state": "STABLE",
                "vpnState": "STABLE",
                "networkSide": "WAN",
                "networkType": "ETHERNET",
                "lastActive": "2026-12-05T00:03:00Z",
            },
        ],
    }


@pytest.fixture
def never_activated_edge() -> Edge:
    """`SIM-1-00020`, never activated, so the vendor reports no links for it."""
    return {
        "id": 1000020,
        "serialNumber": "SIM-1-00020",
        "name": "edge-SIM-1-00020",
        "modelNumber": "edge680",
        "edgeState": "NEVER_ACTIVATED",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "lastContact": "2026-09-01T00:00:00Z",
        "serviceState": "OUT_OF_SERVICE",
        "logicalId": "00000000-0000-4000-8000-0000000f4254",
        "vendorSiteId": 5120,
        "links": [],
    }


@pytest.fixture
def connected_edge() -> Edge:
    """`SIM-1-00021`, connected, with both links stable."""
    return {
        "id": 1000021,
        "serialNumber": "SIM-1-00021",
        "name": "edge-SIM-1-00021",
        "modelNumber": "edge610",
        "edgeState": "CONNECTED",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "lastContact": "2026-12-05T00:03:00Z",
        "serviceState": "IN_SERVICE",
        "logicalId": "00000000-0000-4000-8000-0000000f4255",
        "vendorSiteId": 5121,
        "links": [
            {
                "id": 10000211,
                "edgeId": 1000021,
                "interface": "GE1",
                "displayName": "SIM-1-00021 GE1",
                "ipAddress": "10.1.21.1",
                "state": "STABLE",
                "vpnState": "STABLE",
                "networkSide": "WAN",
                "networkType": "ETHERNET",
                "lastActive": "2026-12-05T00:03:00Z",
            },
            {
                "id": 10000212,
                "edgeId": 1000021,
                "interface": "GE2",
                "displayName": "SIM-1-00021 GE2",
                "ipAddress": "10.1.21.2",
                "state": "STABLE",
                "vpnState": "STABLE",
                "networkSide": "WAN",
                "networkType": "ETHERNET",
                "lastActive": "2026-12-05T00:03:00Z",
            },
        ],
    }


@pytest.fixture
def devices(
    offline_edge: Edge,
    disconnected_link_edge: Edge,
    unmatched_edge: Edge,
    never_activated_edge: Edge,
    connected_edge: Edge,
) -> VendorDevicesResponse:
    """The `host_1` snapshot of all five devices, in the vendor's order."""
    return {
        "host": "host_1",
        "observedAt": "2026-12-05T00:03:00Z",
        "edges": [
            offline_edge,
            disconnected_link_edge,
            unmatched_edge,
            never_activated_edge,
            connected_edge,
        ],
    }


@pytest.fixture
def inventory() -> InventoryIndex:
    """The company rows behind that snapshot: every serial but `SIM-1-00019`,
    plus a `COMPANY-ONLY-*` row no vendor host reports."""
    return {
        "SIM-1-00001": {
            "serialNumber": "SIM-1-00001",
            "edgeId": 1000001,
            "companyId": "C-NORTH",
            "companyName": "Northwind Clinics",
            "siteId": "SITE-1001",
            "siteName": "Chicago site 1001",
            "city": "Chicago",
            "region": "Illinois",
            "utcOffsetHours": -5,
            "managementStatus": "Managed",
            "serviceTier": "Platinum",
            "links": [
                {
                    "interface": "GE1",
                    "circuitId": "CKT-SIM-1-00001-GE1",
                    "carrier": "Metro Fiber",
                    "displayName": "Chicago primary",
                },
                {
                    "interface": "GE2",
                    "circuitId": "CKT-SIM-1-00001-GE2",
                    "carrier": "Coast Cable",
                    "displayName": "Chicago backup",
                },
            ],
        },
        "SIM-1-00016": {
            "serialNumber": "SIM-1-00016",
            "edgeId": 1000016,
            "companyId": "C-FAB",
            "companyName": "Fabrikam Retail",
            "siteId": "SITE-1016",
            "siteName": "Seattle site 1016",
            "city": "Seattle",
            "region": "Washington",
            "utcOffsetHours": -8,
            "managementStatus": "Managed",
            "serviceTier": "Platinum",
            "links": [
                {
                    "interface": "GE1",
                    "circuitId": "CKT-SIM-1-00016-GE1",
                    "carrier": "Metro Fiber",
                    "displayName": "Seattle primary",
                },
                {
                    "interface": "GE2",
                    "circuitId": "CKT-SIM-1-00016-GE2",
                    "carrier": "Coast Cable",
                    "displayName": "Seattle backup",
                },
            ],
        },
        "SIM-1-00020": {
            "serialNumber": "SIM-1-00020",
            "edgeId": 1000020,
            "companyId": "C-HARBOR",
            "companyName": "Harbor Schools",
            "siteId": "SITE-1020",
            "siteName": "Newark site 1020",
            "city": "Newark",
            "region": "New Jersey",
            "utcOffsetHours": -4,
            "managementStatus": "Managed - Priority",
            "serviceTier": "Platinum",
            "links": [
                {
                    "interface": "GE1",
                    "circuitId": "CKT-SIM-1-00020-GE1",
                    "carrier": "Metro Fiber",
                    "displayName": "Newark primary",
                },
                {
                    "interface": "GE2",
                    "circuitId": "CKT-SIM-1-00020-GE2",
                    "carrier": "Coast Cable",
                    "displayName": "Newark backup",
                },
            ],
        },
        "SIM-1-00021": {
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
                },
                {
                    "interface": "GE2",
                    "circuitId": "CKT-SIM-1-00021-GE2",
                    "carrier": "Coast Cable",
                    "displayName": "Dallas backup",
                },
            ],
        },
        "COMPANY-ONLY-001": {
            "serialNumber": "COMPANY-ONLY-001",
            "edgeId": 9000001,
            "companyId": "C-NORTH",
            "companyName": "Northwind Clinics",
            "siteId": "SITE-9001",
            "siteName": "Chicago site 9001",
            "city": "Chicago",
            "region": "Illinois",
            "utcOffsetHours": -5,
            "managementStatus": "Managed",
            "serviceTier": "Platinum",
            "links": [
                {
                    "interface": "GE1",
                    "circuitId": "CKT-COMPANY-ONLY-001-GE1",
                    "carrier": "Metro Fiber",
                    "displayName": "Chicago primary",
                },
                {
                    "interface": "GE2",
                    "circuitId": "CKT-COMPANY-ONLY-001-GE2",
                    "carrier": "Coast Cable",
                    "displayName": "Chicago backup",
                },
            ],
        },
    }


def _link_record(serial_number: str, interface: str, link_state: LinkState) -> Link:
    """One WAN link of `serial_number`, as the vendor reports it."""
    return {
        "id": 1,
        "edgeId": 1000000,
        "interface": interface,
        "displayName": f"{serial_number} {interface}",
        "ipAddress": "10.1.1.1",
        "state": link_state,
        "vpnState": "STABLE",
        "networkSide": "WAN",
        "networkType": "ETHERNET",
        "lastActive": "2026-12-05T00:02:00Z",
    }


def _edge_record(
    serial_number: str, edge_state: EdgeState, link_states: list[LinkState]
) -> Edge:
    """One edge, with one link per state in `link_states`, for the drawn
    snapshots of the property tests."""
    return {
        "id": 1000000,
        "serialNumber": serial_number,
        "name": f"edge-{serial_number}",
        "modelNumber": "edge610",
        "edgeState": edge_state,
        "edgeStateTime": "2026-12-05T00:00:00Z",
        "lastContact": "2026-12-05T00:03:00Z",
        "serviceState": "IN_SERVICE",
        "logicalId": f"00000000-0000-4000-8000-{serial_number}",
        "vendorSiteId": 5100,
        "links": [
            _link_record(serial_number, f"GE{slot}", link_state)
            for slot, link_state in enumerate(link_states, start=1)
        ],
    }


def _snapshot(host: str, edges: list[Edge]) -> VendorDevicesResponse:
    return {"host": host, "observedAt": "2026-12-05T00:03:00Z", "edges": edges}


def test_handles_device_status__connected_device__healthy_device_and_links(
    devices: VendorDevicesResponse, inventory: InventoryIndex, connected_edge: Edge
) -> None:
    connected_devices: VendorDevicesResponse = {**devices, "edges": [connected_edge]}
    inventory_with_connected_edge: InventoryIndex = {
        "SIM-1-00021": inventory["SIM-1-00021"]
    }

    [record] = NetworkEventGenerator(
        connected_devices, inventory_with_connected_edge, "run-1"
    )

    assert record == {
        "schemaVersion": 1,
        "serialNumber": "SIM-1-00021",
        "host": "host_1",
        "observedAt": "2026-12-05T00:03:00Z",
        "edgeState": "CONNECTED",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "deviceStatus": "HEALTHY",
        "links": [
            {
                "interface": "GE1",
                "state": "STABLE",
                "lastActive": "2026-12-05T00:03:00Z",
                "linkStatus": "HEALTHY",
                "circuitId": "CKT-SIM-1-00021-GE1",
                "carrier": "Metro Fiber",
            },
            {
                "interface": "GE2",
                "state": "STABLE",
                "lastActive": "2026-12-05T00:03:00Z",
                "linkStatus": "HEALTHY",
                "circuitId": "CKT-SIM-1-00021-GE2",
                "carrier": "Coast Cable",
            },
        ],
        "inventoryMatched": True,
        "company": {
            "companyId": "C-CONTOSO",
            "companyName": "Contoso Logistics",
            "siteId": "SITE-1021",
            "siteName": "Dallas site 1021",
            "city": "Dallas",
            "region": "Texas",
            "utcOffsetHours": -5,
            "managementStatus": "Managed",
            "serviceTier": "Silver",
        },
        "runId": "run-1",
    }


def test_handles_device_status__offline_device__outage_with_unknown_links(
    devices: VendorDevicesResponse, inventory: InventoryIndex, offline_edge: Edge
) -> None:
    offline_devices: VendorDevicesResponse = {**devices, "edges": [offline_edge]}
    inventory_with_offline_edge: InventoryIndex = {
        "SIM-1-00001": inventory["SIM-1-00001"]
    }

    [record] = NetworkEventGenerator(
        offline_devices, inventory_with_offline_edge, "run-1"
    )

    assert record == {
        "schemaVersion": 1,
        "serialNumber": "SIM-1-00001",
        "host": "host_1",
        "observedAt": "2026-12-05T00:03:00Z",
        "edgeState": "OFFLINE",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "deviceStatus": "OUTAGE",
        "links": [
            {
                "interface": "GE1",
                "state": "DISCONNECTED",
                "lastActive": "2026-09-01T00:00:00Z",
                "linkStatus": "UNKNOWN",
                "circuitId": "CKT-SIM-1-00001-GE1",
                "carrier": "Metro Fiber",
            },
            {
                "interface": "GE2",
                "state": "STABLE",
                "lastActive": "2026-12-05T00:03:00Z",
                "linkStatus": "UNKNOWN",
                "circuitId": "CKT-SIM-1-00001-GE2",
                "carrier": "Coast Cable",
            },
        ],
        "inventoryMatched": True,
        "company": {
            "companyId": "C-NORTH",
            "companyName": "Northwind Clinics",
            "siteId": "SITE-1001",
            "siteName": "Chicago site 1001",
            "city": "Chicago",
            "region": "Illinois",
            "utcOffsetHours": -5,
            "managementStatus": "Managed",
            "serviceTier": "Platinum",
        },
        "runId": "run-1",
    }


def test_handles_device_status__never_activated__not_monitored_without_links(
    devices: VendorDevicesResponse,
    inventory: InventoryIndex,
    never_activated_edge: Edge,
) -> None:
    never_activated_devices: VendorDevicesResponse = {
        **devices,
        "edges": [never_activated_edge],
    }
    inventory_with_never_activated_edge: InventoryIndex = {
        "SIM-1-00020": inventory["SIM-1-00020"]
    }

    [record] = NetworkEventGenerator(
        never_activated_devices, inventory_with_never_activated_edge, "run-1"
    )

    assert record == {
        "schemaVersion": 1,
        "serialNumber": "SIM-1-00020",
        "host": "host_1",
        "observedAt": "2026-12-05T00:03:00Z",
        "edgeState": "NEVER_ACTIVATED",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "deviceStatus": "NOT_MONITORED",
        "links": [],
        "inventoryMatched": True,
        "company": {
            "companyId": "C-HARBOR",
            "companyName": "Harbor Schools",
            "siteId": "SITE-1020",
            "siteName": "Newark site 1020",
            "city": "Newark",
            "region": "New Jersey",
            "utcOffsetHours": -4,
            "managementStatus": "Managed - Priority",
            "serviceTier": "Platinum",
        },
        "runId": "run-1",
    }


def test_handles_inventory__serial_not_in_the_index__no_company_or_circuits(
    devices: VendorDevicesResponse, inventory: InventoryIndex, unmatched_edge: Edge
) -> None:
    unmatched_devices: VendorDevicesResponse = {**devices, "edges": [unmatched_edge]}
    inventory_without_unmatched_edge: InventoryIndex = {
        "COMPANY-ONLY-001": inventory["COMPANY-ONLY-001"]
    }

    [record] = NetworkEventGenerator(
        unmatched_devices, inventory_without_unmatched_edge, "run-1"
    )

    assert record == {
        "schemaVersion": 1,
        "serialNumber": "SIM-1-00019",
        "host": "host_1",
        "observedAt": "2026-12-05T00:03:00Z",
        "edgeState": "CONNECTED",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "deviceStatus": "HEALTHY",
        "links": [
            {
                "interface": "GE1",
                "state": "STABLE",
                "lastActive": "2026-12-05T00:03:00Z",
                "linkStatus": "HEALTHY",
                "circuitId": None,
                "carrier": None,
            },
            {
                "interface": "GE2",
                "state": "STABLE",
                "lastActive": "2026-12-05T00:03:00Z",
                "linkStatus": "HEALTHY",
                "circuitId": None,
                "carrier": None,
            },
        ],
        "inventoryMatched": False,
        "company": None,
        "runId": "run-1",
    }


def test_handles_link_status__connected_device__stable_healthy_disconnected_failed(
    devices: VendorDevicesResponse,
    inventory: InventoryIndex,
    disconnected_link_edge: Edge,
) -> None:
    disconnected_link_devices: VendorDevicesResponse = {
        **devices,
        "edges": [disconnected_link_edge],
    }
    inventory_with_disconnected_link_edge: InventoryIndex = {
        "SIM-1-00016": inventory["SIM-1-00016"]
    }

    [record] = NetworkEventGenerator(
        disconnected_link_devices, inventory_with_disconnected_link_edge, "run-1"
    )

    assert record == {
        "schemaVersion": 1,
        "serialNumber": "SIM-1-00016",
        "host": "host_1",
        "observedAt": "2026-12-05T00:03:00Z",
        "edgeState": "CONNECTED",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "deviceStatus": "HEALTHY",
        "links": [
            {
                "interface": "GE1",
                "state": "DISCONNECTED",
                "lastActive": "2026-09-01T00:00:00Z",
                "linkStatus": "FAILED",
                "circuitId": "CKT-SIM-1-00016-GE1",
                "carrier": "Metro Fiber",
            },
            {
                "interface": "GE2",
                "state": "STABLE",
                "lastActive": "2026-12-05T00:03:00Z",
                "linkStatus": "HEALTHY",
                "circuitId": "CKT-SIM-1-00016-GE2",
                "carrier": "Coast Cable",
            },
        ],
        "inventoryMatched": True,
        "company": {
            "companyId": "C-FAB",
            "companyName": "Fabrikam Retail",
            "siteId": "SITE-1016",
            "siteName": "Seattle site 1016",
            "city": "Seattle",
            "region": "Washington",
            "utcOffsetHours": -8,
            "managementStatus": "Managed",
            "serviceTier": "Platinum",
        },
        "runId": "run-1",
    }


def test_handles_inventory__interface_without_circuit__null_circuit_and_carrier(
    devices: VendorDevicesResponse, inventory: InventoryIndex, connected_edge: Edge
) -> None:
    connected_devices: VendorDevicesResponse = {**devices, "edges": [connected_edge]}
    row = inventory["SIM-1-00021"]
    inventory_without_ge2_circuit: InventoryIndex = {
        "SIM-1-00021": {
            **row,
            "links": [
                circuit for circuit in row["links"] if circuit["interface"] != "GE2"
            ],
        }
    }

    [record] = NetworkEventGenerator(
        connected_devices, inventory_without_ge2_circuit, "run-1"
    )

    assert record == {
        "schemaVersion": 1,
        "serialNumber": "SIM-1-00021",
        "host": "host_1",
        "observedAt": "2026-12-05T00:03:00Z",
        "edgeState": "CONNECTED",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "deviceStatus": "HEALTHY",
        "links": [
            {
                "interface": "GE1",
                "state": "STABLE",
                "lastActive": "2026-12-05T00:03:00Z",
                "linkStatus": "HEALTHY",
                "circuitId": "CKT-SIM-1-00021-GE1",
                "carrier": "Metro Fiber",
            },
            {
                "interface": "GE2",
                "state": "STABLE",
                "lastActive": "2026-12-05T00:03:00Z",
                "linkStatus": "HEALTHY",
                "circuitId": None,
                "carrier": None,
            },
        ],
        "inventoryMatched": True,
        "company": {
            "companyId": "C-CONTOSO",
            "companyName": "Contoso Logistics",
            "siteId": "SITE-1021",
            "siteName": "Dallas site 1021",
            "city": "Dallas",
            "region": "Texas",
            "utcOffsetHours": -5,
            "managementStatus": "Managed",
            "serviceTier": "Silver",
        },
        "runId": "run-1",
    }


def test_handles_snapshot__many_edges_and_links__one_record_each_in_order(
    devices: VendorDevicesResponse, inventory: InventoryIndex
) -> None:
    records = list(NetworkEventGenerator(devices, inventory, "run-1"))

    assert [
        (
            record["serialNumber"],
            [(link["interface"], link["linkStatus"]) for link in record["links"]],
        )
        for record in records
    ] == [
        ("SIM-1-00001", [("GE1", "UNKNOWN"), ("GE2", "UNKNOWN")]),
        ("SIM-1-00016", [("GE1", "FAILED"), ("GE2", "HEALTHY")]),
        ("SIM-1-00019", [("GE1", "HEALTHY"), ("GE2", "HEALTHY")]),
        ("SIM-1-00020", []),
        ("SIM-1-00021", [("GE1", "HEALTHY"), ("GE2", "HEALTHY")]),
    ]


def test_handles_snapshot__another_host_and_time__copies_them_with_the_run_id(
    devices: VendorDevicesResponse,
    inventory: InventoryIndex,
    never_activated_edge: Edge,
) -> None:
    another_host_devices: VendorDevicesResponse = {
        **devices,
        "host": "host_3",
        "observedAt": "2026-12-05T00:18:45Z",
        "edges": [never_activated_edge],
    }
    inventory_with_never_activated_edge: InventoryIndex = {
        "SIM-1-00020": inventory["SIM-1-00020"]
    }
    run_id = "2b9f1c74-5f3e-4a10-9c2d-7e1a8b0d4f66"

    [record] = NetworkEventGenerator(
        another_host_devices, inventory_with_never_activated_edge, run_id
    )

    assert record == {
        "schemaVersion": 1,
        "serialNumber": "SIM-1-00020",
        "host": "host_3",
        "observedAt": "2026-12-05T00:18:45Z",
        "edgeState": "NEVER_ACTIVATED",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "deviceStatus": "NOT_MONITORED",
        "links": [],
        "inventoryMatched": True,
        "company": {
            "companyId": "C-HARBOR",
            "companyName": "Harbor Schools",
            "siteId": "SITE-1020",
            "siteName": "Newark site 1020",
            "city": "Newark",
            "region": "New Jersey",
            "utcOffsetHours": -4,
            "managementStatus": "Managed - Priority",
            "serviceTier": "Platinum",
        },
        "runId": "2b9f1c74-5f3e-4a10-9c2d-7e1a8b0d4f66",
    }


def test_handles_undeclared_state__edge_state__raises_naming_serial_and_value(
    devices: VendorDevicesResponse, inventory: InventoryIndex, connected_edge: Edge
) -> None:
    devices_with_undeclared_edge_state: VendorDevicesResponse = {
        **devices,
        "edges": [{**connected_edge, "edgeState": cast("EdgeState", "SUSPENDED")}],
    }
    inventory_with_connected_edge: InventoryIndex = {
        "SIM-1-00021": inventory["SIM-1-00021"]
    }

    records = NetworkEventGenerator(
        devices_with_undeclared_edge_state, inventory_with_connected_edge, "run-1"
    )

    with pytest.raises(
        UndeclaredVendorState, match=r"SIM-1-00021 reports edgeState 'SUSPENDED'"
    ):
        list(records)


def test_handles_undeclared_state__link_state__raises_naming_serial_and_value(
    devices: VendorDevicesResponse,
    inventory: InventoryIndex,
    disconnected_link_edge: Edge,
) -> None:
    flapping_link: Link = {
        **disconnected_link_edge["links"][0],
        "state": cast("LinkState", "FLAPPING"),
    }
    devices_with_undeclared_link_state: VendorDevicesResponse = {
        **devices,
        "edges": [{**disconnected_link_edge, "links": [flapping_link]}],
    }
    inventory_with_disconnected_link_edge: InventoryIndex = {
        "SIM-1-00016": inventory["SIM-1-00016"]
    }

    records = NetworkEventGenerator(
        devices_with_undeclared_link_state,
        inventory_with_disconnected_link_edge,
        "run-1",
    )

    with pytest.raises(
        UndeclaredVendorState,
        match=r"SIM-1-00016 reports links\[\]\.state 'FLAPPING'",
    ):
        list(records)


def test_handles_undeclared_state__offline_link_state__raises_naming_the_value(
    devices: VendorDevicesResponse, inventory: InventoryIndex, offline_edge: Edge
) -> None:
    flapping_link: Link = {
        **offline_edge["links"][0],
        "state": cast("LinkState", "FLAPPING"),
    }
    devices_with_undeclared_link_state: VendorDevicesResponse = {
        **devices,
        "edges": [{**offline_edge, "links": [flapping_link]}],
    }
    inventory_with_offline_edge: InventoryIndex = {
        "SIM-1-00001": inventory["SIM-1-00001"]
    }

    records = NetworkEventGenerator(
        devices_with_undeclared_link_state, inventory_with_offline_edge, "run-1"
    )

    with pytest.raises(
        UndeclaredVendorState,
        match=r"SIM-1-00001 reports links\[\]\.state 'FLAPPING'",
    ):
        list(records)


def test_handles_link_status__never_activated_undeclared_state__links_not_read(
    devices: VendorDevicesResponse,
    inventory: InventoryIndex,
    never_activated_edge: Edge,
) -> None:
    flapping_link = _link_record("SIM-1-00020", "GE1", cast("LinkState", "FLAPPING"))
    never_activated_devices: VendorDevicesResponse = {
        **devices,
        "edges": [{**never_activated_edge, "links": [flapping_link]}],
    }
    inventory_with_never_activated_edge: InventoryIndex = {
        "SIM-1-00020": inventory["SIM-1-00020"]
    }

    [record] = NetworkEventGenerator(
        never_activated_devices, inventory_with_never_activated_edge, "run-1"
    )

    assert record == {
        "schemaVersion": 1,
        "serialNumber": "SIM-1-00020",
        "host": "host_1",
        "observedAt": "2026-12-05T00:03:00Z",
        "edgeState": "NEVER_ACTIVATED",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "deviceStatus": "NOT_MONITORED",
        "links": [],
        "inventoryMatched": True,
        "company": {
            "companyId": "C-HARBOR",
            "companyName": "Harbor Schools",
            "siteId": "SITE-1020",
            "siteName": "Newark site 1020",
            "city": "Newark",
            "region": "New Jersey",
            "utcOffsetHours": -4,
            "managementStatus": "Managed - Priority",
            "serviceTier": "Platinum",
        },
        "runId": "run-1",
    }


SERIALS = ("SIM-1-00016", "SIM-1-00019", "SIM-1-00021")
"""The pool the drawn edges and the drawn inventory rows both pick from, so a
drawn snapshot mixes serials the index knows with serials it does not."""


def _company_row(serial_number: str) -> CompanyDevice:
    """The inventory row for `serial_number`, with a circuit on GE1 only, so a
    drawn edge has interfaces the row lists and interfaces it does not."""
    return {
        "serialNumber": serial_number,
        "edgeId": 1000000,
        "companyId": "C-FAB",
        "companyName": "Fabrikam Retail",
        "siteId": f"SITE-{serial_number}",
        "siteName": f"Seattle site of {serial_number}",
        "city": "Seattle",
        "region": "Washington",
        "utcOffsetHours": -8,
        "managementStatus": "Managed",
        "serviceTier": "Platinum",
        "links": [
            {
                "interface": "GE1",
                "circuitId": f"CKT-{serial_number}-GE1",
                "carrier": "Metro Fiber",
                "displayName": "Seattle primary",
            }
        ],
    }


def _index(serial_numbers: list[str]) -> InventoryIndex:
    """An index holding `serial_numbers` plus a row no vendor host reports, so
    a drawn index is never empty."""
    return {
        serial_number: _company_row(serial_number)
        for serial_number in [*serial_numbers, "COMPANY-ONLY-001"]
    }


def _snapshots(
    edge_states: tuple[EdgeState, ...] = get_args(EdgeState),
    min_edges: int = 0,
    min_links: int = 0,
) -> st.SearchStrategy[VendorDevicesResponse]:
    """Host snapshots whose states are only ones the vendor contract declares."""
    links = st.lists(
        st.sampled_from(get_args(LinkState)), min_size=min_links, max_size=2
    )
    edges = st.builds(
        _edge_record,
        st.sampled_from(SERIALS),
        st.sampled_from(edge_states),
        links,
    )
    return st.builds(
        _snapshot,
        st.sampled_from(["host_1", "host_2", "host_3"]),
        st.lists(edges, min_size=min_edges, max_size=4),
    )


def _indexes() -> st.SearchStrategy[InventoryIndex]:
    return st.builds(
        _index,
        st.lists(st.sampled_from(SERIALS), unique=True, max_size=len(SERIALS)),
    )


def _run_ids() -> st.SearchStrategy[str]:
    return st.sampled_from(["run-1", "2b9f1c74-5f3e-4a10-9c2d-7e1a8b0d4f66"])


@given(_snapshots(min_edges=1), _indexes(), _run_ids())
def test_handles_device_status__any_snapshot__one_declared_status_per_edge(
    devices: VendorDevicesResponse, inventory: InventoryIndex, run_id: str
) -> None:
    records = list(NetworkEventGenerator(devices, inventory, run_id))

    statuses = [record["deviceStatus"] for record in records]
    assert len(statuses) == len(devices["edges"])
    assert set(statuses) <= DEVICE_STATUSES


@given(
    _snapshots(edge_states=("OFFLINE",), min_edges=1, min_links=1),
    _indexes(),
    _run_ids(),
)
def test_handles_link_status__any_offline_snapshot__no_failed_link(
    devices: VendorDevicesResponse, inventory: InventoryIndex, run_id: str
) -> None:
    records = list(NetworkEventGenerator(devices, inventory, run_id))

    assert {
        link["linkStatus"]
        for record in records
        if record["deviceStatus"] == "OUTAGE"
        for link in record["links"]
    } == {"UNKNOWN"}
