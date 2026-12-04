"""What enrichment promises the publisher: one record per vendor edge.

Each test states its own vendor snapshot, inventory and expected record, so it
reads on its own and the published JSON is visible in the test itself. The
vendor payloads carry only the fields enrichment reads, the way
`test_vendor_api_client.py` writes them.

The property tests cover states no fixed payload lists, including states the
vendor contract does not declare. Their edges and their inventory rows draw
serials from one pool, so a drawn snapshot mixes matched with unmatched
devices, and the drawn inventory always holds a row with no vendor edge.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from typing import Any

from hypothesis import given
from hypothesis import strategies as st

from sdwan_orchestration.enrichment import (
    device_status,
    enrich_devices,
    enrich_edge,
    index_inventory,
    link_status,
)

DEVICE_STATUSES = {"HEALTHY", "OUTAGE", "NOT_MONITORED"}

EDGE_STATES = ("CONNECTED", "OFFLINE", "NEVER_ACTIVATED", "SUSPENDED", "")
"""Every `edgeState` the vendor contract declares, plus two it does not."""


def test_device_status__every_vendor_edge_state__maps_to_its_device_status() -> None:
    states = ["CONNECTED", "OFFLINE", "NEVER_ACTIVATED"]

    assert {state: device_status(state) for state in states} == {
        "CONNECTED": "HEALTHY",
        "OFFLINE": "OUTAGE",
        "NEVER_ACTIVATED": "NOT_MONITORED",
    }


def test_device_status__edge_state_the_contract_does_not_declare__is_not_monitored() -> (
    None
):
    states = ["SUSPENDED", "connected", ""]

    assert {state: device_status(state) for state in states} == {
        "SUSPENDED": "NOT_MONITORED",
        "connected": "NOT_MONITORED",
        "": "NOT_MONITORED",
    }


def test_link_status__connected_edge__maps_every_vendor_link_state() -> None:
    states = ["STABLE", "DISCONNECTED"]

    assert {state: link_status("CONNECTED", state) for state in states} == {
        "STABLE": "HEALTHY",
        "DISCONNECTED": "FAILED",
    }


def test_link_status__edge_that_is_not_connected__is_unknown_whatever_the_link_says() -> (
    None
):
    pairs = [
        ("OFFLINE", "STABLE"),
        ("OFFLINE", "DISCONNECTED"),
        ("NEVER_ACTIVATED", "STABLE"),
        ("SUSPENDED", "DISCONNECTED"),
    ]

    assert {pair: link_status(*pair) for pair in pairs} == {
        ("OFFLINE", "STABLE"): "UNKNOWN",
        ("OFFLINE", "DISCONNECTED"): "UNKNOWN",
        ("NEVER_ACTIVATED", "STABLE"): "UNKNOWN",
        ("SUSPENDED", "DISCONNECTED"): "UNKNOWN",
    }


def test_link_status__link_state_the_contract_does_not_declare__is_unknown() -> None:
    states = ["FLAPPING", "stable", ""]

    assert {state: link_status("CONNECTED", state) for state in states} == {
        "FLAPPING": "UNKNOWN",
        "stable": "UNKNOWN",
        "": "UNKNOWN",
    }


def test_index_inventory__duplicate_serial_and_a_company_only_row__keeps_the_last_row_of_each_serial() -> (
    None
):
    first_row = {
        "serialNumber": "SIM-1-00021",
        "companyId": "C-NORTH",
        "companyName": "Northwind Clinics",
        "siteId": "SITE-1021",
        "siteName": "Chicago site 1021",
        "city": "Chicago",
        "region": "Illinois",
        "utcOffsetHours": -5,
        "managementStatus": "Managed",
        "serviceTier": "Platinum",
        "links": [],
    }
    reprovisioned_row = {
        "serialNumber": "SIM-1-00021",
        "companyId": "C-NORTH",
        "companyName": "Northwind Clinics",
        "siteId": "SITE-1099",
        "siteName": "Chicago site 1099",
        "city": "Chicago",
        "region": "Illinois",
        "utcOffsetHours": -5,
        "managementStatus": "Managed",
        "serviceTier": "Gold",
        "links": [],
    }
    company_only_row = {
        "serialNumber": "COMPANY-ONLY-001",
        "companyId": "C-DATUM",
        "companyName": "Datum Research",
        "siteId": "SITE-9001",
        "siteName": "Reykjavik site 9001",
        "city": "Reykjavik",
        "region": "Iceland",
        "utcOffsetHours": 0,
        "managementStatus": "Unmanaged",
        "serviceTier": "Silver",
        "links": [],
    }

    assert index_inventory(
        {
            "observedAt": "2026-12-04T10:15:30Z",
            "devices": [first_row, company_only_row, reprovisioned_row],
        }
    ) == {
        "SIM-1-00021": reprovisioned_row,
        "COMPANY-ONLY-001": company_only_row,
    }


def test_enrich_edge__connected_with_two_stable_links__healthy_device_and_links() -> (
    None
):
    edge = {
        "serialNumber": "SIM-1-00021",
        "edgeState": "CONNECTED",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "links": [
            {
                "interface": "GE1",
                "state": "STABLE",
                "lastActive": "2026-12-04T10:15:30Z",
            },
            {
                "interface": "GE2",
                "state": "STABLE",
                "lastActive": "2026-12-04T10:15:29Z",
            },
        ],
    }

    assert enrich_edge(
        edge,
        host="host_1",
        observed_at="2026-12-04T10:15:30Z",
        inventory_by_serial={},
        run_id="run-1",
    ) == {
        "schemaVersion": 1,
        "serialNumber": "SIM-1-00021",
        "host": "host_1",
        "observedAt": "2026-12-04T10:15:30Z",
        "edgeState": "CONNECTED",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "deviceStatus": "HEALTHY",
        "links": [
            {
                "interface": "GE1",
                "state": "STABLE",
                "lastActive": "2026-12-04T10:15:30Z",
                "linkStatus": "HEALTHY",
                "circuitId": None,
                "carrier": None,
            },
            {
                "interface": "GE2",
                "state": "STABLE",
                "lastActive": "2026-12-04T10:15:29Z",
                "linkStatus": "HEALTHY",
                "circuitId": None,
                "carrier": None,
            },
        ],
        "inventoryMatched": False,
        "company": None,
        "runId": "run-1",
    }


def test_enrich_edge__connected_with_one_disconnected_link__healthy_device_and_one_failed_link() -> (
    None
):
    edge = {
        "serialNumber": "SIM-2-00034",
        "edgeState": "CONNECTED",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "links": [
            {
                "interface": "GE1",
                "state": "DISCONNECTED",
                "lastActive": "2026-12-04T09:48:00Z",
            },
            {
                "interface": "GE2",
                "state": "STABLE",
                "lastActive": "2026-12-04T10:15:30Z",
            },
        ],
    }

    assert enrich_edge(
        edge,
        host="host_2",
        observed_at="2026-12-04T10:15:30Z",
        inventory_by_serial={},
        run_id="run-1",
    ) == {
        "schemaVersion": 1,
        "serialNumber": "SIM-2-00034",
        "host": "host_2",
        "observedAt": "2026-12-04T10:15:30Z",
        "edgeState": "CONNECTED",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "deviceStatus": "HEALTHY",
        "links": [
            {
                "interface": "GE1",
                "state": "DISCONNECTED",
                "lastActive": "2026-12-04T09:48:00Z",
                "linkStatus": "FAILED",
                "circuitId": None,
                "carrier": None,
            },
            {
                "interface": "GE2",
                "state": "STABLE",
                "lastActive": "2026-12-04T10:15:30Z",
                "linkStatus": "HEALTHY",
                "circuitId": None,
                "carrier": None,
            },
        ],
        "inventoryMatched": False,
        "company": None,
        "runId": "run-1",
    }


def test_enrich_edge__offline_edge__outage_device_and_unknown_links_keeping_raw_state() -> (
    None
):
    edge = {
        "serialNumber": "SIM-3-00007",
        "edgeState": "OFFLINE",
        "edgeStateTime": "2026-12-04T10:02:00Z",
        "links": [
            {
                "interface": "GE1",
                "state": "DISCONNECTED",
                "lastActive": "2026-12-04T10:01:30Z",
            },
            {
                "interface": "GE2",
                "state": "STABLE",
                "lastActive": "2026-12-04T10:01:45Z",
            },
        ],
    }

    assert enrich_edge(
        edge,
        host="host_3",
        observed_at="2026-12-04T10:15:30Z",
        inventory_by_serial={},
        run_id="run-1",
    ) == {
        "schemaVersion": 1,
        "serialNumber": "SIM-3-00007",
        "host": "host_3",
        "observedAt": "2026-12-04T10:15:30Z",
        "edgeState": "OFFLINE",
        "edgeStateTime": "2026-12-04T10:02:00Z",
        "deviceStatus": "OUTAGE",
        "links": [
            {
                "interface": "GE1",
                "state": "DISCONNECTED",
                "lastActive": "2026-12-04T10:01:30Z",
                "linkStatus": "UNKNOWN",
                "circuitId": None,
                "carrier": None,
            },
            {
                "interface": "GE2",
                "state": "STABLE",
                "lastActive": "2026-12-04T10:01:45Z",
                "linkStatus": "UNKNOWN",
                "circuitId": None,
                "carrier": None,
            },
        ],
        "inventoryMatched": False,
        "company": None,
        "runId": "run-1",
    }


def test_enrich_edge__never_activated_edge_with_links__not_monitored_and_no_links() -> (
    None
):
    edge = {
        "serialNumber": "SIM-1-00013",
        "edgeState": "NEVER_ACTIVATED",
        "edgeStateTime": "2026-08-01T00:00:00Z",
        "links": [
            {
                "interface": "GE1",
                "state": "DISCONNECTED",
                "lastActive": "2026-08-01T00:00:00Z",
            }
        ],
    }

    assert enrich_edge(
        edge,
        host="host_1",
        observed_at="2026-12-04T10:15:30Z",
        inventory_by_serial={},
        run_id="run-1",
    ) == {
        "schemaVersion": 1,
        "serialNumber": "SIM-1-00013",
        "host": "host_1",
        "observedAt": "2026-12-04T10:15:30Z",
        "edgeState": "NEVER_ACTIVATED",
        "edgeStateTime": "2026-08-01T00:00:00Z",
        "deviceStatus": "NOT_MONITORED",
        "links": [],
        "inventoryMatched": False,
        "company": None,
        "runId": "run-1",
    }


def test_enrich_edge__serial_in_inventory__company_details_and_a_circuit_for_each_matched_interface() -> (
    None
):
    edge = {
        "serialNumber": "SIM-1-00021",
        "edgeState": "CONNECTED",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "links": [
            {
                "interface": "GE1",
                "state": "STABLE",
                "lastActive": "2026-12-04T10:15:30Z",
            },
            {
                "interface": "GE2",
                "state": "DISCONNECTED",
                "lastActive": "2026-12-04T09:30:00Z",
            },
        ],
    }
    inventory_by_serial = {
        "SIM-1-00021": {
            "serialNumber": "SIM-1-00021",
            "companyId": "C-NORTH",
            "companyName": "Northwind Clinics",
            "siteId": "SITE-1021",
            "siteName": "Chicago site 1021",
            "city": "Chicago",
            "region": "Illinois",
            "utcOffsetHours": -5,
            "managementStatus": "Managed",
            "serviceTier": "Platinum",
            "links": [
                {
                    "interface": "GE1",
                    "circuitId": "CKT-SIM-1-00021-GE1",
                    "carrier": "Metro Fiber",
                    "displayName": "Chicago primary",
                }
            ],
        }
    }

    assert enrich_edge(
        edge,
        host="host_1",
        observed_at="2026-12-04T10:15:30Z",
        inventory_by_serial=inventory_by_serial,
        run_id="run-1",
    ) == {
        "schemaVersion": 1,
        "serialNumber": "SIM-1-00021",
        "host": "host_1",
        "observedAt": "2026-12-04T10:15:30Z",
        "edgeState": "CONNECTED",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "deviceStatus": "HEALTHY",
        "links": [
            {
                "interface": "GE1",
                "state": "STABLE",
                "lastActive": "2026-12-04T10:15:30Z",
                "linkStatus": "HEALTHY",
                "circuitId": "CKT-SIM-1-00021-GE1",
                "carrier": "Metro Fiber",
            },
            {
                "interface": "GE2",
                "state": "DISCONNECTED",
                "lastActive": "2026-12-04T09:30:00Z",
                "linkStatus": "FAILED",
                "circuitId": None,
                "carrier": None,
            },
        ],
        "inventoryMatched": True,
        "company": {
            "companyId": "C-NORTH",
            "companyName": "Northwind Clinics",
            "siteId": "SITE-1021",
            "siteName": "Chicago site 1021",
            "city": "Chicago",
            "region": "Illinois",
            "utcOffsetHours": -5,
            "managementStatus": "Managed",
            "serviceTier": "Platinum",
        },
        "runId": "run-1",
    }


def test_enrich_edge__serial_missing_from_inventory__published_with_no_company() -> (
    None
):
    edge = {
        "serialNumber": "SIM-1-00019",
        "edgeState": "CONNECTED",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "links": [
            {
                "interface": "GE1",
                "state": "STABLE",
                "lastActive": "2026-12-04T10:15:30Z",
            }
        ],
    }
    inventory_by_serial = {
        "SIM-1-00021": {
            "serialNumber": "SIM-1-00021",
            "companyId": "C-NORTH",
            "companyName": "Northwind Clinics",
            "siteId": "SITE-1021",
            "siteName": "Chicago site 1021",
            "city": "Chicago",
            "region": "Illinois",
            "utcOffsetHours": -5,
            "managementStatus": "Managed",
            "serviceTier": "Platinum",
            "links": [
                {
                    "interface": "GE1",
                    "circuitId": "CKT-SIM-1-00021-GE1",
                    "carrier": "Metro Fiber",
                    "displayName": "Chicago primary",
                }
            ],
        }
    }

    assert enrich_edge(
        edge,
        host="host_1",
        observed_at="2026-12-04T10:15:30Z",
        inventory_by_serial=inventory_by_serial,
        run_id="run-1",
    ) == {
        "schemaVersion": 1,
        "serialNumber": "SIM-1-00019",
        "host": "host_1",
        "observedAt": "2026-12-04T10:15:30Z",
        "edgeState": "CONNECTED",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "deviceStatus": "HEALTHY",
        "links": [
            {
                "interface": "GE1",
                "state": "STABLE",
                "lastActive": "2026-12-04T10:15:30Z",
                "linkStatus": "HEALTHY",
                "circuitId": None,
                "carrier": None,
            }
        ],
        "inventoryMatched": False,
        "company": None,
        "runId": "run-1",
    }


def test_enrich_edge__edge_state_the_contract_does_not_declare__not_monitored_with_unknown_links() -> (
    None
):
    edge = {
        "serialNumber": "SIM-2-00050",
        "edgeState": "SUSPENDED",
        "edgeStateTime": "2026-12-04T08:00:00Z",
        "links": [
            {
                "interface": "GE1",
                "state": "STABLE",
                "lastActive": "2026-12-04T07:59:00Z",
            }
        ],
    }

    assert enrich_edge(
        edge,
        host="host_2",
        observed_at="2026-12-04T10:15:30Z",
        inventory_by_serial={},
        run_id="run-1",
    ) == {
        "schemaVersion": 1,
        "serialNumber": "SIM-2-00050",
        "host": "host_2",
        "observedAt": "2026-12-04T10:15:30Z",
        "edgeState": "SUSPENDED",
        "edgeStateTime": "2026-12-04T08:00:00Z",
        "deviceStatus": "NOT_MONITORED",
        "links": [
            {
                "interface": "GE1",
                "state": "STABLE",
                "lastActive": "2026-12-04T07:59:00Z",
                "linkStatus": "UNKNOWN",
                "circuitId": None,
                "carrier": None,
            }
        ],
        "inventoryMatched": False,
        "company": None,
        "runId": "run-1",
    }


def test_enrich_edge__link_state_the_contract_does_not_declare__healthy_device_and_unknown_link() -> (
    None
):
    edge = {
        "serialNumber": "SIM-2-00051",
        "edgeState": "CONNECTED",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "links": [
            {
                "interface": "GE1",
                "state": "FLAPPING",
                "lastActive": "2026-12-04T10:14:00Z",
            },
            {
                "interface": "GE2",
                "state": "STABLE",
                "lastActive": "2026-12-04T10:15:30Z",
            },
        ],
    }

    assert enrich_edge(
        edge,
        host="host_2",
        observed_at="2026-12-04T10:15:30Z",
        inventory_by_serial={},
        run_id="run-1",
    ) == {
        "schemaVersion": 1,
        "serialNumber": "SIM-2-00051",
        "host": "host_2",
        "observedAt": "2026-12-04T10:15:30Z",
        "edgeState": "CONNECTED",
        "edgeStateTime": "2026-09-01T00:00:00Z",
        "deviceStatus": "HEALTHY",
        "links": [
            {
                "interface": "GE1",
                "state": "FLAPPING",
                "lastActive": "2026-12-04T10:14:00Z",
                "linkStatus": "UNKNOWN",
                "circuitId": None,
                "carrier": None,
            },
            {
                "interface": "GE2",
                "state": "STABLE",
                "lastActive": "2026-12-04T10:15:30Z",
                "linkStatus": "HEALTHY",
                "circuitId": None,
                "carrier": None,
            },
        ],
        "inventoryMatched": False,
        "company": None,
        "runId": "run-1",
    }


def test_enrich_devices__one_edge_snapshot__takes_observed_at_from_it_and_carries_run_id() -> (
    None
):
    devices = {
        "host": "host_3",
        "observedAt": "2026-12-04T10:18:45Z",
        "edges": [
            {
                "serialNumber": "SIM-3-00100",
                "edgeState": "CONNECTED",
                "edgeStateTime": "2026-09-01T00:00:00Z",
                "links": [
                    {
                        "interface": "GE1",
                        "state": "STABLE",
                        "lastActive": "2026-12-04T10:18:45Z",
                    }
                ],
            }
        ],
    }

    assert enrich_devices(
        devices, inventory_by_serial={}, run_id="2b9f1c74-run"
    ) == [
        {
            "schemaVersion": 1,
            "serialNumber": "SIM-3-00100",
            "host": "host_3",
            "observedAt": "2026-12-04T10:18:45Z",
            "edgeState": "CONNECTED",
            "edgeStateTime": "2026-09-01T00:00:00Z",
            "deviceStatus": "HEALTHY",
            "links": [
                {
                    "interface": "GE1",
                    "state": "STABLE",
                    "lastActive": "2026-12-04T10:18:45Z",
                    "linkStatus": "HEALTHY",
                    "circuitId": None,
                    "carrier": None,
                }
            ],
            "inventoryMatched": False,
            "company": None,
            "runId": "2b9f1c74-run",
        }
    ]


def test_enrich_devices__host_list_and_a_company_only_row__one_record_per_edge_in_order() -> (
    None
):
    devices = {
        "host": "host_1",
        "observedAt": "2026-12-04T10:15:30Z",
        "edges": [
            {
                "serialNumber": "SIM-1-00021",
                "edgeState": "CONNECTED",
                "edgeStateTime": "2026-09-01T00:00:00Z",
                "links": [
                    {
                        "interface": "GE1",
                        "state": "STABLE",
                        "lastActive": "2026-12-04T10:15:30Z",
                    }
                ],
            },
            {
                "serialNumber": "SIM-1-00019",
                "edgeState": "OFFLINE",
                "edgeStateTime": "2026-12-04T10:05:00Z",
                "links": [
                    {
                        "interface": "GE1",
                        "state": "DISCONNECTED",
                        "lastActive": "2026-12-04T10:04:30Z",
                    }
                ],
            },
            {
                "serialNumber": "SIM-1-00013",
                "edgeState": "NEVER_ACTIVATED",
                "edgeStateTime": "2026-08-01T00:00:00Z",
                "links": [],
            },
        ],
    }
    inventory = {
        "observedAt": "2026-12-04T06:00:00Z",
        "devices": [
            {
                "serialNumber": "SIM-1-00021",
                "companyId": "C-NORTH",
                "companyName": "Northwind Clinics",
                "siteId": "SITE-1021",
                "siteName": "Chicago site 1021",
                "city": "Chicago",
                "region": "Illinois",
                "utcOffsetHours": -5,
                "managementStatus": "Managed",
                "serviceTier": "Platinum",
                "links": [
                    {
                        "interface": "GE1",
                        "circuitId": "CKT-SIM-1-00021-GE1",
                        "carrier": "Metro Fiber",
                        "displayName": "Chicago primary",
                    }
                ],
            },
            {
                "serialNumber": "SIM-1-00013",
                "companyId": "C-NORTH",
                "companyName": "Northwind Clinics",
                "siteId": "SITE-1013",
                "siteName": "Chicago site 1013",
                "city": "Chicago",
                "region": "Illinois",
                "utcOffsetHours": -5,
                "managementStatus": "Managed",
                "serviceTier": "Gold",
                "links": [
                    {
                        "interface": "GE1",
                        "circuitId": "CKT-SIM-1-00013-GE1",
                        "carrier": "Metro Fiber",
                        "displayName": "Chicago primary",
                    }
                ],
            },
            {
                "serialNumber": "COMPANY-ONLY-001",
                "companyId": "C-DATUM",
                "companyName": "Datum Research",
                "siteId": "SITE-9001",
                "siteName": "Reykjavik site 9001",
                "city": "Reykjavik",
                "region": "Iceland",
                "utcOffsetHours": 0,
                "managementStatus": "Unmanaged",
                "serviceTier": "Silver",
                "links": [],
            },
        ],
    }

    records = enrich_devices(
        devices,
        inventory_by_serial=index_inventory(inventory),
        run_id="run-1",
    )

    assert [
        (
            record["serialNumber"],
            record["deviceStatus"],
            len(record["links"]),
            record["inventoryMatched"],
        )
        for record in records
    ] == [
        ("SIM-1-00021", "HEALTHY", 1, True),
        ("SIM-1-00019", "OUTAGE", 1, False),
        ("SIM-1-00013", "NOT_MONITORED", 0, True),
    ]


def test_enrichment__imported_on_its_own__loads_no_dagster_requests_or_kafka() -> None:
    watched = ("confluent_kafka", "dagster", "requests")
    probe = (
        "import sdwan_orchestration.enrichment, sys;"
        f"print(sorted(set(sys.modules) & set({watched!r})))"
    )

    probed = subprocess.run(
        [sys.executable, "-E", "-c", probe],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True,
        text=True,
        check=False,
    )

    assert (probed.returncode, probed.stdout.strip()) == (0, "[]"), probed.stderr


SERIALS = ["SIM-1-00013", "SIM-1-00019", "SIM-1-00021"]
"""The pool both the drawn edges and the drawn inventory rows pick from, so a
snapshot mixes serials the inventory knows with serials it does not."""


def _company_row(serial: str, interfaces: tuple[str, ...]) -> dict[str, Any]:
    """One inventory row, with a circuit on each of `interfaces`."""
    return {
        "serialNumber": serial,
        "companyId": "C-NORTH",
        "companyName": "Northwind Clinics",
        "siteId": f"SITE-{serial}",
        "siteName": f"Chicago site of {serial}",
        "city": "Chicago",
        "region": "Illinois",
        "utcOffsetHours": -5,
        "managementStatus": "Managed",
        "serviceTier": "Platinum",
        "links": [
            {
                "interface": interface,
                "circuitId": f"CKT-{serial}-{interface}",
                "carrier": "Metro Fiber",
                "displayName": f"Chicago {interface}",
            }
            for interface in interfaces
        ],
    }


def _inventory_of(serials: list[str]) -> dict[str, Any]:
    """An inventory holding `serials` plus a row with no vendor edge at all."""
    return {
        "observedAt": "2026-12-04T06:00:00Z",
        "devices": [_company_row(serial, ("GE1", "GE2")) for serial in serials]
        + [_company_row("COMPANY-ONLY-001", ())],
    }


def _any_link() -> st.SearchStrategy[dict[str, Any]]:
    """A WAN link whose `state` may be one the vendor contract never declares."""
    return st.fixed_dictionaries(
        {
            "interface": st.sampled_from(["GE1", "GE2", "GE3"]),
            "state": st.sampled_from(["STABLE", "DISCONNECTED", "FLAPPING", ""]),
            "lastActive": st.just("2026-12-04T10:15:00Z"),
        }
    )


def _any_edge(
    edge_states: tuple[str, ...], min_links: int
) -> st.SearchStrategy[dict[str, Any]]:
    """An edge whose `edgeState` may be one the vendor contract never declares."""
    return st.fixed_dictionaries(
        {
            "serialNumber": st.sampled_from(SERIALS),
            "edgeState": st.sampled_from(edge_states),
            "edgeStateTime": st.just("2026-12-04T09:00:00Z"),
            "links": st.lists(_any_link(), min_size=min_links, max_size=3),
        }
    )


def _any_host_snapshot(
    edge_states: tuple[str, ...] = EDGE_STATES,
    min_edges: int = 0,
    min_links: int = 0,
) -> st.SearchStrategy[dict[str, Any]]:
    return st.fixed_dictionaries(
        {
            "host": st.sampled_from(["host_1", "host_2", "host_3"]),
            "observedAt": st.just("2026-12-04T10:15:30Z"),
            "edges": st.lists(
                _any_edge(edge_states, min_links), min_size=min_edges, max_size=6
            ),
        }
    )


def _any_inventory() -> st.SearchStrategy[dict[str, Any]]:
    return st.builds(
        _inventory_of,
        st.lists(
            st.sampled_from(SERIALS), unique=True, min_size=1, max_size=len(SERIALS)
        ),
    )


def _any_run_id() -> st.SearchStrategy[str]:
    return st.sampled_from(["run-1", "2b9f1c74-run", "0"])


@given(_any_host_snapshot(), _any_inventory(), _any_run_id())
def test_enrich_devices__any_host_snapshot__gives_every_record_one_known_device_status(
    devices: dict[str, Any], inventory: dict[str, Any], run_id: str
) -> None:
    records = enrich_devices(
        devices, inventory_by_serial=index_inventory(inventory), run_id=run_id
    )

    statuses = [record["deviceStatus"] for record in records]
    assert (len(statuses), set(statuses) - DEVICE_STATUSES) == (
        len(devices["edges"]),
        set(),
    )


@given(
    _any_host_snapshot(edge_states=("OFFLINE",), min_edges=1, min_links=1),
    _any_inventory(),
    _any_run_id(),
)
def test_enrich_devices__any_offline_host_snapshot__gives_every_link_unknown_and_none_failed(
    devices: dict[str, Any], inventory: dict[str, Any], run_id: str
) -> None:
    records = enrich_devices(
        devices, inventory_by_serial=index_inventory(inventory), run_id=run_id
    )

    assert {
        link["linkStatus"] for record in records for link in record["links"]
    } == {"UNKNOWN"}


@given(_any_host_snapshot(), _any_inventory(), _any_run_id())
def test_enrich_devices__any_host_snapshot__keeps_one_record_per_edge_in_order(
    devices: dict[str, Any], inventory: dict[str, Any], run_id: str
) -> None:
    records = enrich_devices(
        devices, inventory_by_serial=index_inventory(inventory), run_id=run_id
    )

    assert [record["serialNumber"] for record in records] == [
        edge["serialNumber"] for edge in devices["edges"]
    ]


@given(_any_host_snapshot(), _any_inventory(), _any_run_id())
def test_enrich_devices__any_host_snapshot__matches_company_exactly_for_a_serial_in_inventory(
    devices: dict[str, Any], inventory: dict[str, Any], run_id: str
) -> None:
    inventory_by_serial = index_inventory(inventory)

    records = enrich_devices(
        devices, inventory_by_serial=inventory_by_serial, run_id=run_id
    )

    assert [
        (record["serialNumber"], record["inventoryMatched"], record["company"] is None)
        for record in records
    ] == [
        (
            edge["serialNumber"],
            edge["serialNumber"] in inventory_by_serial,
            edge["serialNumber"] not in inventory_by_serial,
        )
        for edge in devices["edges"]
    ]


@given(_any_host_snapshot(min_edges=1), _any_inventory(), _any_run_id())
def test_enrich_devices__any_host_snapshot__carries_the_run_id_on_every_record(
    devices: dict[str, Any], inventory: dict[str, Any], run_id: str
) -> None:
    records = enrich_devices(
        devices, inventory_by_serial=index_inventory(inventory), run_id=run_id
    )

    assert {record["runId"] for record in records} == {run_id}
