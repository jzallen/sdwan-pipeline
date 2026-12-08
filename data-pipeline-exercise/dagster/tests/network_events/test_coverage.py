"""The comparison behind the `company_inventory` coverage check."""

from sdwan_orchestration.network_events.coverage import (
    unpolled_hosts,
    unreported_serials,
)

INVENTORY = ["SIM-1-00001", "SIM-2-00001", "COMPANY-ONLY-002", "COMPANY-ONLY-001"]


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


def test_unreported_serials__host_no_longer_listed__still_lists_the_rows_only_it_reports() -> None:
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



def test_unpolled_hosts__listed_hosts_with_no_stored_serials__lists_them_sorted() -> None:
    result = unpolled_hosts(
        {"host_2": ["SIM-2-00001"], "host_old": []},
        ["host_3", "host_2", "host_1"],
    )

    assert result == ["host_1", "host_3"]


def test_unpolled_hosts__nothing_stored__lists_every_listed_host() -> None:
    assert unpolled_hosts({}, ["host_2", "host_1"]) == ["host_1", "host_2"]
