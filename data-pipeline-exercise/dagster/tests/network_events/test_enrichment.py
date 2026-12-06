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
consulted.
"""

from __future__ import annotations

from typing import cast

import pytest

from sdwan_orchestration.network_events.enrichment import NetworkEventGenerator
from sdwan_orchestration.network_events.models import UndeclaredVendorState
from sdwan_orchestration.vendor_api.schemas import (
    Edge,
    EdgeState,
    InventoryIndex,
    Link,
    LinkState,
    VendorDevicesResponse,
)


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


def test_handles_snapshot__two_edges__one_record_per_edge_in_vendor_order(
    devices: VendorDevicesResponse,
    inventory: InventoryIndex,
    disconnected_link_edge: Edge,
    never_activated_edge: Edge,
) -> None:
    two_edge_devices: VendorDevicesResponse = {
        **devices,
        "edges": [disconnected_link_edge, never_activated_edge],
    }
    inventory_with_both_edges: InventoryIndex = {
        "SIM-1-00016": inventory["SIM-1-00016"],
        "SIM-1-00020": inventory["SIM-1-00020"],
    }

    records = list(
        NetworkEventGenerator(two_edge_devices, inventory_with_both_edges, "run-1")
    )

    assert records == [
        {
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
        },
        {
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
        },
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
