"""The comparison behind the `company_inventory` coverage check."""

from sdwan_orchestration.network_events.coverage import (
    InventoryCoverage,
    inventory_coverage,
)

INVENTORY = ["SIM-1-00001", "SIM-2-00001", "COMPANY-ONLY-002", "COMPANY-ONLY-001"]


def test_inventory_coverage__rows_no_listed_host_reports__lists_them_sorted() -> None:
    result = inventory_coverage(
        INVENTORY,
        {"host_1": ["SIM-1-00001", "SIM-1-00019"], "host_2": ["SIM-2-00001"]},
        ["host_1", "host_2"],
    )

    assert result == InventoryCoverage(
        unreported_serials=["COMPANY-ONLY-001", "COMPANY-ONLY-002"],
        hosts_without_serials=[],
    )


def test_inventory_coverage__every_row_reported__lists_none() -> None:
    result = inventory_coverage(
        ["SIM-1-00001", "SIM-2-00001"],
        {"host_1": ["SIM-1-00001"], "host_2": ["SIM-2-00001"]},
        ["host_1", "host_2"],
    )

    assert result == InventoryCoverage(unreported_serials=[], hosts_without_serials=[])


def test_inventory_coverage__host_no_longer_listed__its_stored_serials_do_not_count() -> None:
    result = inventory_coverage(
        INVENTORY,
        {
            "host_1": ["SIM-1-00001"],
            "host_2": ["SIM-2-00001"],
            "host_old": ["COMPANY-ONLY-001", "COMPANY-ONLY-002"],
        },
        ["host_1", "host_2"],
    )

    assert result == InventoryCoverage(
        unreported_serials=["COMPANY-ONLY-001", "COMPANY-ONLY-002"],
        hosts_without_serials=[],
    )


def test_inventory_coverage__listed_host_without_stored_serials__compares_nothing() -> None:
    result = inventory_coverage(
        INVENTORY,
        {"host_1": ["SIM-1-00001"]},
        ["host_4", "host_1", "host_2"],
    )

    assert result == InventoryCoverage(
        unreported_serials=[], hosts_without_serials=["host_2", "host_4"]
    )


def test_inventory_coverage__host_stored_with_no_device__still_compares() -> None:
    result = inventory_coverage(
        ["SIM-1-00001"], {"host_1": ["SIM-1-00001"], "host_2": []}, ["host_1", "host_2"]
    )

    assert result == InventoryCoverage(unreported_serials=[], hosts_without_serials=[])
