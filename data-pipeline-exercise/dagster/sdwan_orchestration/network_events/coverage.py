"""Which company inventory rows no listed vendor host reports.

Plain Python, so the comparison is unit-testable without Dagster. The
`company_inventory` check in `network_events.inventory_check` hands it the
stored inventory, the serials each poll run stored for its host, and the hosts
the latest poll tick listed.

Only the listed hosts count. A host that `GET /vendor/hosts` no longer lists
keeps its old serials in storage, and comparing against them would hide a row
whose device has gone.

The check asks `hosts_without_serials` first. A listed host with no stored
serials yet, a new host before its first poll run finishes, makes
`unreported_serials` meaningless: its devices may be exactly the rows that look
unreported.
"""

from collections.abc import Collection, Iterable, Mapping


def hosts_without_serials(
    stored_serials: Mapping[str, Collection[str]], listed_hosts: Iterable[str]
) -> list[str]:
    """The listed hosts with no stored serials, sorted."""
    return sorted(set(listed_hosts) - stored_serials.keys())


def unreported_serials(
    inventory_serials: Iterable[str],
    stored_serials: Mapping[str, Collection[str]],
    listed_hosts: Iterable[str],
) -> list[str]:
    """The inventory serials no listed host reports, sorted.

    Every listed host must have stored serials; see `hosts_without_serials`.
    Hosts in `stored_serials` that are not listed are ignored.
    """
    reported = set().union(*(stored_serials[host] for host in listed_hosts))
    return sorted(set(inventory_serials) - reported)
