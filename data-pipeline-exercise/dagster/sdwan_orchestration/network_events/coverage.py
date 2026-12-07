"""Which company inventory rows no listed vendor host reports.

Plain Python, so the comparison is unit-testable without Dagster. The
`company_inventory` check in `network_events.inventory_check` hands it the
stored inventory, the serials each poll run stored for its host, and the hosts
the latest poll tick listed.

Only the listed hosts count. A host that `GET /vendor/hosts` no longer lists
keeps its old serials in storage, and comparing against them would hide a row
whose device has gone. A listed host with no stored serials yet, a new host
before its first poll run finishes, makes the comparison impossible rather
than failing: its devices may be exactly the rows that look unreported.
"""

from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass


@dataclass(frozen=True)
class InventoryCoverage:
    """The outcome of one comparison.

    `hosts_without_serials` is empty when the comparison was made. When it is
    not, the comparison was not made and `unreported_serials` is empty.
    """

    unreported_serials: list[str]
    hosts_without_serials: list[str]


def inventory_coverage(
    inventory_serials: Iterable[str],
    stored_serials: Mapping[str, Collection[str]],
    listed_hosts: Iterable[str],
) -> InventoryCoverage:
    """The inventory serials none of `listed_hosts` reports, sorted.

    `stored_serials` maps a host to the serials its latest poll run stored. It
    may hold hosts that are not listed; they are ignored.
    """
    hosts = sorted(set(listed_hosts))
    missing = [host for host in hosts if host not in stored_serials]
    if missing:
        return InventoryCoverage(unreported_serials=[], hosts_without_serials=missing)
    reported = {serial for host in hosts for serial in stored_serials[host]}
    return InventoryCoverage(
        unreported_serials=sorted(set(inventory_serials) - reported),
        hosts_without_serials=[],
    )
