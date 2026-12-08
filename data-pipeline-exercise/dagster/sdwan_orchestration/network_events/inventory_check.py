"""A daily warning about company inventory rows no vendor host reports.

A `COMPANY-ONLY-*` row has no vendor device, so no poll publishes it and
nothing else would show it. This check lists those rows once a day. It
compares the stored `company_inventory` rows with the serials each poll run
stored for its host as `vendor_serials_by_host`. Its one vendor call is
`GET /vendor/hosts`, which answers at once; it never fetches a host's devices,
which takes minutes, nor calls `GET /company/inventory`.

Only the hosts `GET /vendor/hosts` lists now count, because the `vendor_hosts`
partitions keep every host ever listed, with their last stored serials.

The check runs in a job of its own, on its own schedule, half an hour after
the inventory refresh. It is in no poll run, since a warning every three
minutes about the same rows is noise, and the inventory refresh job leaves it
out, so it warns once a day. Its severity is `WARN`: an inventory row with no
device is a paperwork question, not a broken pipeline.

Runs the automation condition sensor starts for `company_inventory` leave it
out too, but no selection says so. Such a run request names no checks, and
Dagster then adds every check on the asset, whatever the sensor targets. Once a
check on the asset has an automation condition, the request names its checks,
and a check whose condition is false is left out. So the check has a
condition that is never true. The sensor must still target the check: Dagster
gives a condition no sensor targets a stopped default sensor of its own, which
replaces the running one `sdwan_orchestration.definitions` declares.

A listed host that no poll run has stored serials for yet, which is every host
on a fresh instance, is a result, not an error: the check warns, naming those
hosts, instead of comparing, since every row such a host reports would look
unreported.

It lives in `network_events` rather than `inventory` because it reads the poll
runs' assets, and `network_events` already imports `inventory`.
"""

import dagster as dg

from sdwan_orchestration.inventory.assets import company_inventory
from sdwan_orchestration.network_events.coverage import (
    unpolled_hosts,
    unreported_serials,
)
from sdwan_orchestration.network_events.jobs import SERIALS_ASSET
from sdwan_orchestration.vendor_api.resource import VendorApiResource

DAILY_AT_HALF_PAST_MIDNIGHT = "30 0 * * *"
"""Half an hour after the inventory refresh at midnight UTC, so a refreshed
inventory is checked the same night."""

CHECK_JOB_NAME = "company_inventory_coverage"

NEVER = (
    dg.AutomationCondition.initial_evaluation()
    & ~dg.AutomationCondition.initial_evaluation()
).with_label("never: runs from its own job")
"""A condition that is never true. As the check's condition, it keeps the
check out of the runs the automation condition sensor starts for
`company_inventory`; see the module docstring."""


@dg.asset_check(
    asset=company_inventory,
    name="every_row_has_a_vendor_device",
    description=(
        "Warns about inventory rows whose serial no host GET /vendor/hosts "
        "lists reports, from the serials the poll runs stored."
    ),
    additional_ins={
        "vendor_serials_by_host": dg.AssetIn(
            SERIALS_ASSET,
            partition_mapping=dg.AllPartitionMapping(),
            # Unpolled hosts are skipped by the load, and with no host polled
            # yet the input is None; the check names the listed ones.
            metadata={"allow_missing_partitions": True},
        )
    },
    automation_condition=NEVER,
)
def every_row_has_a_vendor_device(
    company_inventory: dict,
    vendor_serials_by_host: dict | None,
    vendor_api: VendorApiResource,
) -> dg.AssetCheckResult:
    """Compare the stored inventory with the listed hosts' stored serials."""
    vendor_reported_hosts = [entry["host"] for entry in vendor_api.list_hosts()]
    stored_serials = vendor_serials_by_host or {}
    unpolled = unpolled_hosts(stored_serials, vendor_reported_hosts)
    if unpolled:
        return dg.AssetCheckResult(
            passed=False,
            severity=dg.AssetCheckSeverity.WARN,
            description=(
                f"{len(unpolled)} listed host(s) not polled yet, so the "
                f"inventory was not compared: {', '.join(unpolled)}."
            ),
            metadata={
                "unpolled_count": len(unpolled),
                "unpolled_hosts": unpolled,
            },
        )
    unreported = unreported_serials(
        company_inventory, stored_serials, vendor_reported_hosts
    )
    return dg.AssetCheckResult(
        passed=not unreported,
        severity=dg.AssetCheckSeverity.WARN,
        description=(
            f"{len(unreported)} inventory row(s) no listed host reports."
            if unreported
            else "Every inventory row is reported by a listed host."
        ),
        metadata={
            "unreported_count": len(unreported),
            "unreported_serials": unreported,
        },
    )


company_inventory_coverage_job = dg.define_asset_job(
    name=CHECK_JOB_NAME,
    selection=dg.AssetSelection.checks(every_row_has_a_vendor_device),
    description=(
        "Lists the inventory rows no listed vendor host reports, from stored "
        "data only."
    ),
)

company_inventory_coverage_daily_schedule = dg.ScheduleDefinition(
    name="company_inventory_coverage_daily",
    job=company_inventory_coverage_job,
    cron_schedule=DAILY_AT_HALF_PAST_MIDNIGHT,
    default_status=dg.DefaultScheduleStatus.RUNNING,
    description=(
        "Checks once a day, at 00:30 UTC, for inventory rows no vendor host "
        "reports."
    ),
)
