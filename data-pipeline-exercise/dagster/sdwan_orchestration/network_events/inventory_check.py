"""A daily warning about company inventory rows no vendor host reports.

A `COMPANY-ONLY-*` row has no vendor device, so no poll publishes it and
nothing else would show it. This check lists those rows once a day, from
stored data only: the `company_inventory` rows, and the serials each poll run
stored for its host as `vendor_host_serials`. It calls neither the vendor API
nor `GET /company/inventory`.

Only the hosts the latest poll tick listed count, because the `vendor_hosts`
partitions keep every host ever listed. The sensor stores no host list, so the
check takes it from the poll runs' tags: the newest `poll_tick` value, then the
`host` tag of each poll run with that value. A run the tick asked for counts
whether or not it has finished, since its host's earlier run stored serials.

The check runs in a job of its own, on its own schedule, half an hour after
the inventory refresh. It is in no poll run, since a warning every three
minutes about the same rows is noise, and the inventory refresh job leaves it
out, so it warns once a day. Its severity is `WARN`: an inventory row with no
device is a paperwork question, not a broken pipeline.

It lives in `network_events` rather than `inventory` because it reads the poll
job's tags and assets, and `network_events` already imports `inventory`.

This module must not use `from __future__ import annotations`. Dagster 1.13
compares the `context` annotation with its context classes without resolving
it, so a string annotation fails at import.
"""

import dagster as dg

from sdwan_orchestration.inventory.assets import company_inventory
from sdwan_orchestration.network_events.coverage import inventory_coverage
from sdwan_orchestration.network_events.jobs import (
    HOST_TAG,
    POLL_JOB_NAME,
    SERIALS_ASSET,
    TICK_TAG,
)

DAILY_AT_HALF_PAST_MIDNIGHT = "30 0 * * *"
"""Half an hour after the inventory refresh at midnight UTC, so a refreshed
inventory is checked the same night."""

CHECK_JOB_NAME = "company_inventory_coverage"


def latest_tick_hosts(instance: dg.DagsterInstance) -> tuple[str, list[str]] | None:
    """The newest `poll_tick` value and the hosts its poll runs poll, sorted.

    `None` if no run carries a `poll_tick` tag yet. Tick values are UTC
    ISO-8601 to the second, so the newest is the greatest string.
    """
    ticks = [
        value
        for key, values in instance.get_run_tags(tag_keys=[TICK_TAG])
        if key == TICK_TAG
        for value in values
    ]
    if not ticks:
        return None
    tick = max(ticks)
    runs = instance.get_run_records(
        dg.RunsFilter(job_name=POLL_JOB_NAME, tags={TICK_TAG: tick})
    )
    hosts = {
        record.dagster_run.tags[HOST_TAG]
        for record in runs
        if HOST_TAG in record.dagster_run.tags
    }
    return tick, sorted(hosts)


@dg.asset_check(
    asset=company_inventory,
    name="every_row_has_a_vendor_device",
    description=(
        "Warns about inventory rows whose serial no host listed by the latest "
        "poll tick reports, from stored serials only."
    ),
    additional_ins={
        "vendor_host_serials": dg.AssetIn(
            SERIALS_ASSET,
            partition_mapping=dg.AllPartitionMapping(),
            # A host listed for the first time has no stored partition until
            # its first run finishes; the check says so instead of failing.
            metadata={"allow_missing_partitions": True},
        )
    },
)
def every_row_has_a_vendor_device(
    context: dg.AssetCheckExecutionContext,
    company_inventory: dict,
    vendor_host_serials: dict,
) -> dg.AssetCheckResult:
    """Compare the stored inventory with the latest tick's hosts' serials."""
    latest = latest_tick_hosts(context.instance)
    if latest is None:
        return dg.AssetCheckResult(
            passed=True,
            severity=dg.AssetCheckSeverity.WARN,
            description="Not compared: no poll tick has listed any host yet.",
        )
    tick, hosts = latest
    coverage = inventory_coverage(company_inventory, vendor_host_serials, hosts)
    base_metadata = {"poll_tick": tick, "hosts": hosts}
    if coverage.hosts_without_serials:
        return dg.AssetCheckResult(
            passed=True,
            severity=dg.AssetCheckSeverity.WARN,
            description=(
                f"Not compared: poll tick {tick} listed host(s) with no stored "
                "serials yet: " + ", ".join(coverage.hosts_without_serials) + "."
            ),
            metadata={
                **base_metadata,
                "hosts_without_serials": coverage.hosts_without_serials,
            },
        )
    unreported = coverage.unreported_serials
    return dg.AssetCheckResult(
        passed=not unreported,
        severity=dg.AssetCheckSeverity.WARN,
        description=(
            f"{len(unreported)} inventory row(s) no listed host reports."
            if unreported
            else "Every inventory row is reported by a listed host."
        ),
        metadata={
            **base_metadata,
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
