"""The three-minute poll of the vendor hosts: partitions, job and schedule.

Only wiring lives here. A host is a static partition of
`network_events_published`, so the hosts are polled in one run each and a slow
host delays no other. What a run does is owned elsewhere:
`network_events.enrichment` builds the records one at a time as
`NetworkEventsPublisherResource` draws and publishes them in one flushed batch,
so a host's records are never all held in memory. An empty batch is the
publisher's to skip -- a host with no device is a fact, not a special case.

The inventory arrives as an asset input, so Dagster loads the rows the
`company_inventory` asset stored through the IO manager. A poll never calls
`GET /company/inventory`: that route is expensive and the inventory changes
with company paperwork, not every three minutes.

`HOST_RUN_LIMITS` is why the schedule has a body instead of being a plain
`ScheduleDefinition`. A host can take longer to poll than the three minutes to
the next tick, and `host_3` is slow enough that one overlap is normal, so each
tick counts the runs of this job in flight for a host and asks for a run only
below that host's limit. At the limit the tick asks for nothing rather than
queueing a run for later: a snapshot published ten minutes after its tick is
one a consumer already has a fresher reading for. Only an unfinished run
counts, so a failed run never blocks the next tick.

This module must not use `from __future__ import annotations`. Dagster 1.13
compares the `context` annotation with its context classes without resolving
it, so a string annotation fails at import with "Cannot annotate `context`
parameter with type dg.AssetExecutionContext".
"""

import dagster as dg

from sdwan_orchestration.network_events.enrichment import NetworkEventGenerator
from sdwan_orchestration.network_events.resources import NetworkEventsPublisherResource
from sdwan_orchestration.vendor_api.resource import VendorApiResource
from sdwan_orchestration.vendor_api.schemas import VendorHost

EVERY_THREE_MINUTES = "*/3 * * * *"
"""The poll cadence: a consumer sees a device's state change within a few
minutes of the vendor seeing it."""

POLL_JOB_NAME = "network_events_poll"

HOST_TAG = "host"
"""The run tag that says which vendor host a run polls, for filtering runs in
the UI."""

PARTITION_TAG = "dagster/partition"
"""The tag Dagster puts on every partitioned run, naming its partition.

The schedule counts in flight runs by it rather than by `HOST_TAG`, so a poll
launched by hand or by a backfill, which carries no `host` tag, still counts
against its host's limit. Spelled out because Dagster exports it only from a
private module.
"""

HOST_RUN_LIMITS = {"host_1": 1, "host_2": 1, "host_3": 2}
"""How many runs of the poll job may be in flight per host, and the hosts.

`host_3` answers slower than the three minutes between two ticks, so its runs
are allowed to overlap once; one run at a time is enough for the others.
"""

HOST_PARTITIONS = dg.StaticPartitionsDefinition(list(HOST_RUN_LIMITS))
"""One partition per polled host, drawn from the limits so the hosts are named
in one place."""

RUNS_IN_FLIGHT = (
    dg.DagsterRunStatus.QUEUED,
    dg.DagsterRunStatus.NOT_STARTED,
    dg.DagsterRunStatus.STARTING,
    dg.DagsterRunStatus.STARTED,
    dg.DagsterRunStatus.CANCELING,
)
"""Every status of a run that may still publish, listed rather than derived
from a private Dagster module. A `SUCCESS`, `FAILURE` or `CANCELED` run has
published whatever it was going to publish and holds no host back."""


def _host_entry(hosts: list[VendorHost], host: str) -> VendorHost:
    """The `GET /vendor/hosts` entry a run polls, or a failure naming the host."""
    for entry in hosts:
        if entry["host"] == host:
            return entry
    listed = ", ".join(entry["host"] for entry in hosts) or "no host at all"
    raise dg.Failure(
        f"The vendor API does not list host {host!r}: GET /vendor/hosts lists "
        f"{listed}, so this partition has no devices path to poll. Check "
        f"VENDOR_API_BASE and the partition keys of HOST_RUN_LIMITS in "
        f"sdwan_orchestration/network_events/jobs.py against the hosts the "
        f"vendor API lists."
    )


@dg.asset(
    partitions_def=HOST_PARTITIONS,
    description=(
        "One network-events record per device of one vendor host, enriched "
        "from the stored company inventory and published as one batch."
    ),
)
def network_events_published(
    context: dg.AssetExecutionContext,
    company_inventory: dict,
    vendor_api: VendorApiResource,
    network_events_publisher: NetworkEventsPublisherResource,
) -> None:
    """Read this partition's host once and publish its records as one batch."""
    host_entry = _host_entry(vendor_api.list_hosts(), context.partition_key)
    records = NetworkEventGenerator(
        vendor_api.fetch_host_devices(host_entry),
        company_inventory,
        run_id=context.run.run_id,
    )
    network_events_publisher.publish(records)
    context.add_output_metadata({"records": len(records)})


network_events_poll_job = dg.define_asset_job(
    name=POLL_JOB_NAME,
    selection=dg.AssetSelection.assets(network_events_published),
    description="Polls one vendor host and publishes its devices' readings.",
)
"""One poll of one host. The job takes its partitions from the asset it
selects; passing `partitions_def` here is redundant and deprecated in Dagster
1.13."""


@dg.schedule(
    name="network_events_poll_every_3_minutes",
    cron_schedule=EVERY_THREE_MINUTES,
    job=network_events_poll_job,
    default_status=dg.DefaultScheduleStatus.RUNNING,
    description=(
        "Asks for one poll run per vendor host every three minutes, skipping a "
        "host that is already at its allowed number of runs in flight."
    ),
)
def network_events_poll_schedule(
    context: dg.ScheduleEvaluationContext,
) -> list[dg.RunRequest] | dg.SkipReason:
    """One run request per host below its limit, or a skip saying why not.

    The run key carries the tick's time, so a tick the daemon retries submits
    each host once while the next tick polls every host again.
    """
    run_requests = []
    held_back = []
    for host, limit in HOST_RUN_LIMITS.items():
        in_flight = len(
            context.instance.get_run_records(
                dg.RunsFilter(
                    job_name=POLL_JOB_NAME,
                    tags={PARTITION_TAG: host},
                    statuses=RUNS_IN_FLIGHT,
                )
            )
        )
        if in_flight >= limit:
            reason = f"{host} has {in_flight} of its {limit} allowed run(s) in flight"
            context.log.info(f"{reason}, so this tick does not poll it.")
            held_back.append(reason)
            continue
        run_requests.append(
            dg.RunRequest(
                partition_key=host,
                tags={HOST_TAG: host},
                run_key=f"{context.scheduled_execution_time.isoformat()}/{host}",
            )
        )
    if run_requests:
        return run_requests
    return dg.SkipReason(f"No host polled: {'; '.join(held_back)}.")
