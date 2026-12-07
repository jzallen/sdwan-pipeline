"""Which company inventory rows no listed vendor host reports.

Plain Python, so the comparison is unit-testable without Dagster. The
`company_inventory` check in `network_events.inventory_check` hands it the
stored inventory, the serials each poll run stored for its host, and the hosts
`GET /vendor/hosts` lists.

Only the listed hosts count. A host that `GET /vendor/hosts` no longer lists
keeps its old serials in storage, and comparing against them would hide a row
whose device has gone.
"""

from collections.abc import Collection, Iterable, Mapping


def unreported_serials(
    inventory_serials: Iterable[str],
    stored_serials: Mapping[str, Collection[str]],
    listed_hosts: Iterable[str],
) -> list[str]:
    """The inventory serials no listed host reports, sorted.

    A listed host with no stored serials reports none. Hosts in
    `stored_serials` that are not listed are ignored.
    """
    reported = set().union(*(stored_serials.get(host, ()) for host in listed_hosts))
    return sorted(set(inventory_serials) - reported)
