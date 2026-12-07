"""The comparison behind the `company_inventory` coverage check."""

from sdwan_orchestration.network_events.coverage import (
    hosts_without_serials,
    unreported_serials,
)

INVENTORY = ["SIM-1-00001", "SIM-2-00001", "COMPANY-ONLY-002", "COMPANY-ONLY-001"]


def test_hosts_without_serials__listed_hosts_not_stored__lists_them_sorted() -> None:
    result = hosts_without_serials(
        {"host_1": ["SIM-1-00001"], "host_old": []}, ["host_4", "host_1", "host_2"]
    )

    assert result == ["host_2", "host_4"]


def test_hosts_without_serials__every_listed_host_stored__lists_none() -> None:
    result = hosts_without_serials(
        {"host_1": ["SIM-1-00001"], "host_2": []}, ["host_1", "host_2"]
    )

    assert result == []


def test_unreported_serials__rows_no_listed_host_reports__lists_them_sorted() -> None:
    result = unreported_serials(
        INVENTORY,
        {"host_1": ["SIM-1-00001", "SIM-1-00019"], "host_2": ["SIM-2-00001"]},
        ["host_1", "host_2"],
    )

    assert result == ["COMPANY-ONLY-001", "COMPANY-ONLY-002"]


def test_unreported_serials__every_row_reported__lists_none() -> None:
    result = unreported_serials(
        ["SIM-1-00001", "SIM-2-00001"],
        {"host_1": ["SIM-1-00001"], "host_2": ["SIM-2-00001"]},
        ["host_1", "host_2"],
    )

    assert result == []


def test_unreported_serials__host_no_longer_listed__its_stored_serials_do_not_count() -> None:
    result = unreported_serials(
        INVENTORY,
        {
            "host_1": ["SIM-1-00001"],
            "host_2": ["SIM-2-00001"],
            "host_old": ["COMPANY-ONLY-001", "COMPANY-ONLY-002"],
        },
        ["host_1", "host_2"],
    )

    assert result == ["COMPANY-ONLY-001", "COMPANY-ONLY-002"]
