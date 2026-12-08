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


def unpolled_hosts(
    vendor_reported_serials: Mapping[str, Collection[str]],
    vendor_reported_hosts: Iterable[str],
) -> list[str]:
    """The hosts in `vendor_reported_hosts` with no stored serials, sorted.

    None of these hosts' polls has succeeded yet, so `unreported_serials`
    cannot compare against them: call it only when this list is empty.
    """
    return sorted(set(vendor_reported_hosts) - set(vendor_reported_serials))


def unreported_serials(
    inventory_serials: Iterable[str],
    vendor_reported_serials: Mapping[str, Collection[str]],
    vendor_reported_hosts: Iterable[str],
) -> list[str]:
    """The inventory serials no host in `vendor_reported_hosts` reports, sorted.

    `vendor_reported_serials` maps a host to the serials its latest poll run
    stored. An entry for a host not in `vendor_reported_hosts` is ignored. A
    host in `vendor_reported_hosts` with no entry raises `KeyError`: none of
    its polls has succeeded, so there is nothing to compare its devices with;
    `unpolled_hosts` names those hosts first.
    """
    reported = set().union(
        *(vendor_reported_serials[host] for host in vendor_reported_hosts)
    )
    return sorted(set(inventory_serials) - reported)
