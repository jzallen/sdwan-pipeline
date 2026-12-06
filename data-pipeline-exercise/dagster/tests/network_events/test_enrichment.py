"""What `enrich` promises a publisher: one `network-events` record per edge.

Each test states its own vendor snapshot, its own inventory index and the whole
record it expects, so the published JSON is readable in the test itself and a
field that should have been dropped fails the test by appearing. The payloads
are full vendor shapes, the ones the simulator really answers with, so they
type-check against `vendor_api.schemas` and carry the fields ADR-0001 does not
publish.

The property tests draw only states the vendor contract declares, taken from
the client's own `EdgeState` and `LinkState`, and check what must hold for
every snapshot of them rather than one payload's values.
"""

from __future__ import annotations

from typing import cast, get_args

import pytest
from hypothesis import given
from hypothesis import strategies as st

from sdwan_orchestration.network_events.enrichment import (
    UndeclaredVendorState,
    enrich,
)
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


def test_enrich__connected_edge_with_two_stable_links__healthy_device_and_links() -> (
    None
):
    devices: VendorDevicesResponse = {
        "host": "host_1",
        "observedAt": "2026-12-05T00:03:00Z",
        "edges": [
            {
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
        ],
    }
    inventory: InventoryIndex = {}

    assert enrich(devices, inventory, "run-1") == [
        {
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
    ]


def test_enrich__connected_edge_with_one_disconnected_link__healthy_device_and_one_failed_link() -> (
    None
):
    devices: VendorDevicesResponse = {
        "host": "host_1",
        "observedAt": "2026-12-05T00:03:00Z",
        "edges": [
            {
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
        ],
    }
    inventory: InventoryIndex = {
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
        }
    }

    assert enrich(devices, inventory, "run-1") == [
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
        }
    ]


def test_enrich__offline_edge__outage_device_and_unknown_links_keeping_their_raw_state() -> (
    None
):
    devices: VendorDevicesResponse = {
        "host": "host_2",
        "observedAt": "2026-12-05T00:03:00Z",
        "edges": [
            {
                "id": 2000005,
                "serialNumber": "SIM-2-00005",
                "name": "edge-SIM-2-00005",
                "modelNumber": "edge610",
                "edgeState": "OFFLINE",
                "edgeStateTime": "2026-12-05T00:00:00Z",
                "lastContact": "2026-12-05T00:00:00Z",
                "serviceState": "IN_SERVICE",
                "logicalId": "00000000-0000-4000-8000-0000001e8485",
                "vendorSiteId": 5205,
                "links": [
                    {
                        "id": 20000051,
                        "edgeId": 2000005,
                        "interface": "GE1",
                        "displayName": "SIM-2-00005 GE1",
                        "ipAddress": "10.2.5.1",
                        "state": "DISCONNECTED",
                        "vpnState": "STABLE",
                        "networkSide": "WAN",
                        "networkType": "ETHERNET",
                        "lastActive": "2026-12-05T00:00:00Z",
                    },
                    {
                        "id": 20000052,
                        "edgeId": 2000005,
                        "interface": "GE2",
                        "displayName": "SIM-2-00005 GE2",
                        "ipAddress": "10.2.5.2",
                        "state": "STABLE",
                        "vpnState": "STABLE",
                        "networkSide": "WAN",
                        "networkType": "ETHERNET",
                        "lastActive": "2026-12-05T00:02:00Z",
                    },
                ],
            }
        ],
    }
    inventory: InventoryIndex = {}

    assert enrich(devices, inventory, "run-1") == [
        {
            "schemaVersion": 1,
            "serialNumber": "SIM-2-00005",
            "host": "host_2",
            "observedAt": "2026-12-05T00:03:00Z",
            "edgeState": "OFFLINE",
            "edgeStateTime": "2026-12-05T00:00:00Z",
            "deviceStatus": "OUTAGE",
            "links": [
                {
                    "interface": "GE1",
                    "state": "DISCONNECTED",
                    "lastActive": "2026-12-05T00:00:00Z",
                    "linkStatus": "UNKNOWN",
                    "circuitId": None,
                    "carrier": None,
                },
                {
                    "interface": "GE2",
                    "state": "STABLE",
                    "lastActive": "2026-12-05T00:02:00Z",
                    "linkStatus": "UNKNOWN",
                    "circuitId": None,
                    "carrier": None,
                },
            ],
            "inventoryMatched": False,
            "company": None,
            "runId": "run-1",
        }
    ]


def test_enrich__never_activated_edge_with_links__not_monitored_device_and_no_links() -> (
    None
):
    devices: VendorDevicesResponse = {
        "host": "host_3",
        "observedAt": "2026-12-05T00:03:00Z",
        "edges": [
            {
                "id": 3000020,
                "serialNumber": "SIM-3-00020",
                "name": "edge-SIM-3-00020",
                "modelNumber": "edge680",
                "edgeState": "NEVER_ACTIVATED",
                "edgeStateTime": "2026-09-01T00:00:00Z",
                "lastContact": "2026-09-01T00:00:00Z",
                "serviceState": "OUT_OF_SERVICE",
                "logicalId": "00000000-0000-4000-8000-0000002dc6d4",
                "vendorSiteId": 5320,
                "links": [
                    {
                        "id": 30000201,
                        "edgeId": 3000020,
                        "interface": "GE1",
                        "displayName": "SIM-3-00020 GE1",
                        "ipAddress": "10.3.20.1",
                        "state": "DISCONNECTED",
                        "vpnState": "STABLE",
                        "networkSide": "WAN",
                        "networkType": "ETHERNET",
                        "lastActive": "2026-09-01T00:00:00Z",
                    }
                ],
            }
        ],
    }
    inventory: InventoryIndex = {
        "SIM-3-00020": {
            "serialNumber": "SIM-3-00020",
            "edgeId": 3000020,
            "companyId": "C-HARBOR",
            "companyName": "Harbor Schools",
            "siteId": "SITE-3020",
            "siteName": "Newark site 3020",
            "city": "Newark",
            "region": "New Jersey",
            "utcOffsetHours": -4,
            "managementStatus": "Managed - Priority",
            "serviceTier": "Platinum",
            "links": [
                {
                    "interface": "GE1",
                    "circuitId": "CKT-SIM-3-00020-GE1",
                    "carrier": "Metro Fiber",
                    "displayName": "Newark primary",
                }
            ],
        }
    }

    assert enrich(devices, inventory, "run-1") == [
        {
            "schemaVersion": 1,
            "serialNumber": "SIM-3-00020",
            "host": "host_3",
            "observedAt": "2026-12-05T00:03:00Z",
            "edgeState": "NEVER_ACTIVATED",
            "edgeStateTime": "2026-09-01T00:00:00Z",
            "deviceStatus": "NOT_MONITORED",
            "links": [],
            "inventoryMatched": True,
            "company": {
                "companyId": "C-HARBOR",
                "companyName": "Harbor Schools",
                "siteId": "SITE-3020",
                "siteName": "Newark site 3020",
                "city": "Newark",
                "region": "New Jersey",
                "utcOffsetHours": -4,
                "managementStatus": "Managed - Priority",
                "serviceTier": "Platinum",
            },
            "runId": "run-1",
        }
    ]


def test_enrich__serial_in_the_index__nine_company_fields_and_a_circuit_for_each_listed_interface() -> (
    None
):
    devices: VendorDevicesResponse = {
        "host": "host_2",
        "observedAt": "2026-12-05T00:03:00Z",
        "edges": [
            {
                "id": 2000034,
                "serialNumber": "SIM-2-00034",
                "name": "edge-SIM-2-00034",
                "modelNumber": "edge640",
                "edgeState": "CONNECTED",
                "edgeStateTime": "2026-09-01T00:00:00Z",
                "lastContact": "2026-12-05T00:03:00Z",
                "serviceState": "IN_SERVICE",
                "logicalId": "00000000-0000-4000-8000-0000001e84a2",
                "vendorSiteId": 5234,
                "links": [
                    {
                        "id": 20000341,
                        "edgeId": 2000034,
                        "interface": "GE1",
                        "displayName": "SIM-2-00034 GE1",
                        "ipAddress": "10.2.34.1",
                        "state": "STABLE",
                        "vpnState": "STABLE",
                        "networkSide": "WAN",
                        "networkType": "ETHERNET",
                        "lastActive": "2026-12-05T00:03:00Z",
                    },
                    {
                        "id": 20000342,
                        "edgeId": 2000034,
                        "interface": "GE2",
                        "displayName": "SIM-2-00034 GE2",
                        "ipAddress": "10.2.34.2",
                        "state": "STABLE",
                        "vpnState": "STABLE",
                        "networkSide": "WAN",
                        "networkType": "ETHERNET",
                        "lastActive": "2026-12-05T00:03:00Z",
                    },
                ],
            }
        ],
    }
    inventory: InventoryIndex = {
        "SIM-2-00034": {
            "serialNumber": "SIM-2-00034",
            "edgeId": 2000034,
            "companyId": "C-FAB",
            "companyName": "Fabrikam Retail",
            "siteId": "SITE-2034",
            "siteName": "Seattle site 2034",
            "city": "Seattle",
            "region": "Washington",
            "utcOffsetHours": -8,
            "managementStatus": "Managed",
            "serviceTier": "Platinum",
            "links": [
                {
                    "interface": "GE1",
                    "circuitId": "CKT-SIM-2-00034-GE1",
                    "carrier": "Metro Fiber",
                    "displayName": "Seattle primary",
                }
            ],
        }
    }

    assert enrich(devices, inventory, "run-1") == [
        {
            "schemaVersion": 1,
            "serialNumber": "SIM-2-00034",
            "host": "host_2",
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
                    "circuitId": "CKT-SIM-2-00034-GE1",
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
                "companyId": "C-FAB",
                "companyName": "Fabrikam Retail",
                "siteId": "SITE-2034",
                "siteName": "Seattle site 2034",
                "city": "Seattle",
                "region": "Washington",
                "utcOffsetHours": -8,
                "managementStatus": "Managed",
                "serviceTier": "Platinum",
            },
            "runId": "run-1",
        }
    ]


def test_enrich__serial_missing_from_the_index__published_without_company_or_circuits() -> (
    None
):
    devices: VendorDevicesResponse = {
        "host": "host_1",
        "observedAt": "2026-12-05T00:03:00Z",
        "edges": [
            {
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
                    }
                ],
            }
        ],
    }
    inventory: InventoryIndex = {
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
                }
            ],
        }
    }

    assert enrich(devices, inventory, "run-1") == [
        {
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
                }
            ],
            "inventoryMatched": False,
            "company": None,
            "runId": "run-1",
        }
    ]


def test_enrich__edge_state_the_vendor_contract_does_not_declare__refuses_naming_device_and_state() -> (
    None
):
    devices: VendorDevicesResponse = {
        "host": "host_1",
        "observedAt": "2026-12-05T00:03:00Z",
        "edges": [
            {
                "id": 1000021,
                "serialNumber": "SIM-1-00021",
                "name": "edge-SIM-1-00021",
                "modelNumber": "edge610",
                "edgeState": cast("EdgeState", "SUSPENDED"),
                "edgeStateTime": "2026-12-05T00:00:00Z",
                "lastContact": "2026-12-05T00:00:00Z",
                "serviceState": "IN_SERVICE",
                "logicalId": "00000000-0000-4000-8000-0000000f4255",
                "vendorSiteId": 5121,
                "links": [],
            }
        ],
    }
    inventory: InventoryIndex = {}

    with pytest.raises(
        UndeclaredVendorState, match=r"SIM-1-00021 reports edgeState 'SUSPENDED'"
    ):
        enrich(devices, inventory, "run-1")


def test_enrich__link_state_the_vendor_contract_does_not_declare__refuses_naming_device_and_state() -> (
    None
):
    devices: VendorDevicesResponse = {
        "host": "host_1",
        "observedAt": "2026-12-05T00:03:00Z",
        "edges": [
            {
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
                        "state": cast("LinkState", "FLAPPING"),
                        "vpnState": "STABLE",
                        "networkSide": "WAN",
                        "networkType": "ETHERNET",
                        "lastActive": "2026-12-05T00:02:00Z",
                    }
                ],
            }
        ],
    }
    inventory: InventoryIndex = {}

    with pytest.raises(
        UndeclaredVendorState,
        match=r"SIM-1-00021 reports links\[\]\.state 'FLAPPING'",
    ):
        enrich(devices, inventory, "run-1")


def test_enrich__link_state_the_contract_does_not_declare_on_an_offline_edge__refuses_though_the_status_would_be_unknown() -> (
    None
):
    devices: VendorDevicesResponse = {
        "host": "host_2",
        "observedAt": "2026-12-05T00:03:00Z",
        "edges": [
            {
                "id": 2000005,
                "serialNumber": "SIM-2-00005",
                "name": "edge-SIM-2-00005",
                "modelNumber": "edge610",
                "edgeState": "OFFLINE",
                "edgeStateTime": "2026-12-05T00:00:00Z",
                "lastContact": "2026-12-05T00:00:00Z",
                "serviceState": "IN_SERVICE",
                "logicalId": "00000000-0000-4000-8000-0000001e8485",
                "vendorSiteId": 5205,
                "links": [
                    {
                        "id": 20000051,
                        "edgeId": 2000005,
                        "interface": "GE1",
                        "displayName": "SIM-2-00005 GE1",
                        "ipAddress": "10.2.5.1",
                        "state": cast("LinkState", "FLAPPING"),
                        "vpnState": "STABLE",
                        "networkSide": "WAN",
                        "networkType": "ETHERNET",
                        "lastActive": "2026-12-05T00:00:00Z",
                    }
                ],
            }
        ],
    }
    inventory: InventoryIndex = {}

    with pytest.raises(
        UndeclaredVendorState,
        match=r"SIM-2-00005 reports links\[\]\.state 'FLAPPING'",
    ):
        enrich(devices, inventory, "run-1")


def test_enrich__link_state_the_contract_does_not_declare_on_a_never_activated_edge__refuses_though_the_link_is_dropped() -> (
    None
):
    devices: VendorDevicesResponse = {
        "host": "host_3",
        "observedAt": "2026-12-05T00:03:00Z",
        "edges": [
            {
                "id": 3000020,
                "serialNumber": "SIM-3-00020",
                "name": "edge-SIM-3-00020",
                "modelNumber": "edge680",
                "edgeState": "NEVER_ACTIVATED",
                "edgeStateTime": "2026-09-01T00:00:00Z",
                "lastContact": "2026-09-01T00:00:00Z",
                "serviceState": "OUT_OF_SERVICE",
                "logicalId": "00000000-0000-4000-8000-0000002dc6d4",
                "vendorSiteId": 5320,
                "links": [
                    {
                        "id": 30000201,
                        "edgeId": 3000020,
                        "interface": "GE1",
                        "displayName": "SIM-3-00020 GE1",
                        "ipAddress": "10.3.20.1",
                        "state": cast("LinkState", "FLAPPING"),
                        "vpnState": "STABLE",
                        "networkSide": "WAN",
                        "networkType": "ETHERNET",
                        "lastActive": "2026-09-01T00:00:00Z",
                    }
                ],
            }
        ],
    }
    inventory: InventoryIndex = {}

    with pytest.raises(
        UndeclaredVendorState,
        match=r"SIM-3-00020 reports links\[\]\.state 'FLAPPING'",
    ):
        enrich(devices, inventory, "run-1")


def test_enrich__snapshot_of_its_own_host_and_time__takes_host_observed_at_and_run_id_from_its_arguments() -> (
    None
):
    devices: VendorDevicesResponse = {
        "host": "host_3",
        "observedAt": "2026-12-05T00:18:45Z",
        "edges": [
            {
                "id": 3000100,
                "serialNumber": "SIM-3-00100",
                "name": "edge-SIM-3-00100",
                "modelNumber": "edge680",
                "edgeState": "CONNECTED",
                "edgeStateTime": "2026-09-01T00:00:00Z",
                "lastContact": "2026-12-05T00:18:45Z",
                "serviceState": "IN_SERVICE",
                "logicalId": "00000000-0000-4000-8000-0000002dc714",
                "vendorSiteId": 5320,
                "links": [
                    {
                        "id": 30001001,
                        "edgeId": 3000100,
                        "interface": "GE1",
                        "displayName": "SIM-3-00100 GE1",
                        "ipAddress": "10.3.100.1",
                        "state": "STABLE",
                        "vpnState": "STABLE",
                        "networkSide": "WAN",
                        "networkType": "ETHERNET",
                        "lastActive": "2026-12-05T00:18:45Z",
                    }
                ],
            }
        ],
    }
    inventory: InventoryIndex = {}

    assert enrich(devices, inventory, "2b9f1c74-5f3e-4a10-9c2d-7e1a8b0d4f66") == [
        {
            "schemaVersion": 1,
            "serialNumber": "SIM-3-00100",
            "host": "host_3",
            "observedAt": "2026-12-05T00:18:45Z",
            "edgeState": "CONNECTED",
            "edgeStateTime": "2026-09-01T00:00:00Z",
            "deviceStatus": "HEALTHY",
            "links": [
                {
                    "interface": "GE1",
                    "state": "STABLE",
                    "lastActive": "2026-12-05T00:18:45Z",
                    "linkStatus": "HEALTHY",
                    "circuitId": None,
                    "carrier": None,
                }
            ],
            "inventoryMatched": False,
            "company": None,
            "runId": "2b9f1c74-5f3e-4a10-9c2d-7e1a8b0d4f66",
        }
    ]


def test_enrich__host_snapshot_of_several_states_and_a_row_with_no_edge__one_record_per_edge_in_vendor_order() -> (
    None
):
    devices: VendorDevicesResponse = {
        "host": "host_1",
        "observedAt": "2026-12-05T00:03:00Z",
        "edges": [
            {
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
                    }
                ],
            },
            {
                "id": 1000019,
                "serialNumber": "SIM-1-00019",
                "name": "edge-SIM-1-00019",
                "modelNumber": "edge710",
                "edgeState": "OFFLINE",
                "edgeStateTime": "2026-12-05T00:00:00Z",
                "lastContact": "2026-12-05T00:00:00Z",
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
                        "state": "DISCONNECTED",
                        "vpnState": "STABLE",
                        "networkSide": "WAN",
                        "networkType": "ETHERNET",
                        "lastActive": "2026-12-05T00:00:00Z",
                    }
                ],
            },
            {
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
            },
        ],
    }
    inventory: InventoryIndex = {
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
                }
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
                }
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
                }
            ],
        },
    }

    assert enrich(devices, inventory, "run-1") == [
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
                }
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
            "serialNumber": "SIM-1-00019",
            "host": "host_1",
            "observedAt": "2026-12-05T00:03:00Z",
            "edgeState": "OFFLINE",
            "edgeStateTime": "2026-12-05T00:00:00Z",
            "deviceStatus": "OUTAGE",
            "links": [
                {
                    "interface": "GE1",
                    "state": "DISCONNECTED",
                    "lastActive": "2026-12-05T00:00:00Z",
                    "linkStatus": "UNKNOWN",
                    "circuitId": None,
                    "carrier": None,
                }
            ],
            "inventoryMatched": False,
            "company": None,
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


SERIALS = ("SIM-1-00016", "SIM-1-00019", "SIM-1-00021")
"""The pool the drawn edges and the drawn inventory rows both pick from, so a
drawn snapshot mixes serials the index knows with serials it does not."""


def _link(serial_number: str, interface: str, link_state: LinkState) -> Link:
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


def _edge(
    serial_number: str, edge_state: EdgeState, link_states: list[LinkState]
) -> Edge:
    """One edge of a drawn snapshot, with one link per state in `link_states`."""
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
            _link(serial_number, f"GE{slot}", link_state)
            for slot, link_state in enumerate(link_states, start=1)
        ],
    }


def _snapshot(host: str, edges: list[Edge]) -> VendorDevicesResponse:
    return {"host": host, "observedAt": "2026-12-05T00:03:00Z", "edges": edges}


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
    """An index holding `serial_numbers` plus a row no vendor host reports."""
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
        _edge, st.sampled_from(SERIALS), st.sampled_from(edge_states), links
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


@given(_snapshots(), _indexes(), _run_ids())
def test_enrich__any_snapshot_of_declared_states__gives_every_record_one_declared_device_status(
    devices: VendorDevicesResponse, inventory: InventoryIndex, run_id: str
) -> None:
    records = enrich(devices, inventory, run_id)

    statuses = [record["deviceStatus"] for record in records]
    assert (len(statuses), set(statuses) - DEVICE_STATUSES) == (
        len(devices["edges"]),
        set(),
    )


@given(
    _snapshots(edge_states=("OFFLINE",), min_edges=1, min_links=1),
    _indexes(),
    _run_ids(),
)
def test_enrich__any_snapshot_of_offline_edges__never_gives_an_outage_record_a_failed_link(
    devices: VendorDevicesResponse, inventory: InventoryIndex, run_id: str
) -> None:
    records = enrich(devices, inventory, run_id)

    assert {
        link["linkStatus"]
        for record in records
        if record["deviceStatus"] == "OUTAGE"
        for link in record["links"]
    } == {"UNKNOWN"}
