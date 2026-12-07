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
    vendor_reported_serials: Mapping[str, Collection[str]],
    vendor_reported_hosts: Iterable[str],
) -> list[str]:
    """The inventory serials no host in `vendor_reported_hosts` reports, sorted.

    `vendor_reported_serials` maps a host to the serials its latest poll run
    stored. A host in `vendor_reported_hosts` with no entry there reports
    none, and an entry for a host not in `vendor_reported_hosts` is ignored.
    """
    reported = set().union(
        *(vendor_reported_serials.get(host, ()) for host in vendor_reported_hosts)
    )
    return sorted(set(inventory_serials) - reported)
