"""What `build_inventory_index` makes of the company inventory rows."""

from __future__ import annotations

from sdwan_orchestration.inventory.index import build_inventory_index


def test_build_inventory_index__row_with_two_links__keys_the_unchanged_row_by_serial() -> (
    None
):
    index = build_inventory_index(
        {
            "observedAt": "2026-03-04T09:00:00Z",
            "devices": [
                {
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
                }
            ],
        }
    )

    assert index == {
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
        }
    }


def test_build_inventory_index__company_only_row__indexes_it_like_any_other() -> None:
    index = build_inventory_index(
        {
            "observedAt": "2026-03-04T09:00:00Z",
            "devices": [
                {
                    "serialNumber": "COMPANY-ONLY-001",
                    "edgeId": 0,
                    "companyId": "C-FABRIKAM",
                    "companyName": "Fabrikam Retail",
                    "siteId": "SITE-9007",
                    "siteName": "Lisbon site 9007",
                    "city": "Lisbon",
                    "region": "Lisboa",
                    "utcOffsetHours": 0,
                    "managementStatus": "Pending install",
                    "serviceTier": "Bronze",
                    "links": [],
                }
            ],
        }
    )

    assert index == {
        "COMPANY-ONLY-001": {
            "serialNumber": "COMPANY-ONLY-001",
            "edgeId": 0,
            "companyId": "C-FABRIKAM",
            "companyName": "Fabrikam Retail",
            "siteId": "SITE-9007",
            "siteName": "Lisbon site 9007",
            "city": "Lisbon",
            "region": "Lisboa",
            "utcOffsetHours": 0,
            "managementStatus": "Pending install",
            "serviceTier": "Bronze",
            "links": [],
        }
    }


def test_build_inventory_index__repeated_serial_number__keeps_the_last_row() -> None:
    index = build_inventory_index(
        {
            "observedAt": "2026-03-04T09:00:00Z",
            "devices": [
                {
                    "serialNumber": "SIM-1-00021",
                    "edgeId": 1000021,
                    "companyId": "C-OLD",
                    "companyName": "Old owner",
                    "siteId": "SITE-1",
                    "siteName": "Old site",
                    "city": "Dallas",
                    "region": "Texas",
                    "utcOffsetHours": -5,
                    "managementStatus": "Managed",
                    "serviceTier": "Bronze",
                    "links": [],
                },
                {
                    "serialNumber": "SIM-1-00021",
                    "edgeId": 1000021,
                    "companyId": "C-NEW",
                    "companyName": "New owner",
                    "siteId": "SITE-2",
                    "siteName": "New site",
                    "city": "Dallas",
                    "region": "Texas",
                    "utcOffsetHours": -5,
                    "managementStatus": "Managed",
                    "serviceTier": "Gold",
                    "links": [],
                },
            ],
        }
    )

    assert index == {
        "SIM-1-00021": {
            "serialNumber": "SIM-1-00021",
            "edgeId": 1000021,
            "companyId": "C-NEW",
            "companyName": "New owner",
            "siteId": "SITE-2",
            "siteName": "New site",
            "city": "Dallas",
            "region": "Texas",
            "utcOffsetHours": -5,
            "managementStatus": "Managed",
            "serviceTier": "Gold",
            "links": [],
        }
    }


def test_build_inventory_index__inventory_without_devices__is_empty() -> None:
    index = build_inventory_index(
        {"observedAt": "2026-03-04T09:00:00Z", "devices": []}
    )

    assert index == {}
