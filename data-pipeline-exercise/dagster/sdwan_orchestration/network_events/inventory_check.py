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

It lives in `network_events` rather than `inventory` because it reads the poll
runs' assets, and `network_events` already imports `inventory`.
"""

import dagster as dg

from sdwan_orchestration.inventory.assets import company_inventory
from sdwan_orchestration.network_events.coverage import unreported_serials
from sdwan_orchestration.network_events.jobs import SERIALS_ASSET
from sdwan_orchestration.vendor_api.resource import VendorApiResource

DAILY_AT_HALF_PAST_MIDNIGHT = "30 0 * * *"
"""Half an hour after the inventory refresh at midnight UTC, so a refreshed
inventory is checked the same night."""

CHECK_JOB_NAME = "company_inventory_coverage"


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
            # Unpolled hosts are skipped by the load; a listed host among
            # them then fails the comparison with a KeyError naming it.
            metadata={"allow_missing_partitions": True},
        )
    },
)
def every_row_has_a_vendor_device(
    company_inventory: dict,
    vendor_serials_by_host: dict,
    vendor_api: VendorApiResource,
) -> dg.AssetCheckResult:
    """Compare the stored inventory with the listed hosts' stored serials."""
    vendor_reported_hosts = [entry["host"] for entry in vendor_api.list_hosts()]
    unreported = unreported_serials(
        company_inventory, vendor_serials_by_host, vendor_reported_hosts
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
