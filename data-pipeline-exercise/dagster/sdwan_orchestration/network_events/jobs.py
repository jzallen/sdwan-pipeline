"""The three-minute poll of the vendor hosts: partitions, job and sensor.

Only wiring lives here. Each vendor host is a dynamic partition of
`network_events_published`, so the hosts are polled in one run each, in
parallel, and a slow host delays no other. What a run does is owned elsewhere:
`network_events.enrichment` builds the records one at a time as
`NetworkEventsPublisherResource` draws and publishes them in one flushed batch,
so a host's records are never all held in memory. An empty batch is the
publisher's to skip -- a host with no device is a fact, not a special case.

The hosts come from the vendor API, not from this module. Each sensor tick
calls `GET /vendor/hosts` once, adds any host it has not seen as a partition,
and hands each run the host entry it read in the run's config, so a run polls
exactly the host the tick listed and never calls `GET /vendor/hosts` itself. A
sensor rather than a schedule does this because only a sensor can add dynamic
partitions.

The inventory arrives as an asset input, so Dagster loads the rows the
`company_inventory` asset stored through the IO manager. A poll never calls
`GET /company/inventory`: that route is expensive and the inventory changes
with company paperwork, not every three minutes. Until the inventory has been
stored once, the sensor skips its ticks, since a run would have nothing to
load.

A host can take longer to poll than the three minutes to the next tick, so up
to `MAX_RUNS_IN_FLIGHT_PER_HOST` runs of one host may overlap. A host that
finishes inside three minutes never overlaps, so every host gets the same
limit. At the limit the tick asks for nothing rather than queueing a run for
later: a snapshot published ten minutes after its tick is one a consumer
already has a fresher reading for. Only an unfinished run counts, so a failed
run never blocks the next tick.

This module must not use `from __future__ import annotations`. Dagster 1.13
compares the `context` annotation with its context classes without resolving
it, so a string annotation fails at import with "Cannot annotate `context`
parameter with type dg.AssetExecutionContext".
"""

import dagster as dg

from sdwan_orchestration.inventory.assets import company_inventory
from sdwan_orchestration.network_events.enrichment import NetworkEventGenerator
from sdwan_orchestration.network_events.resources import NetworkEventsPublisherResource
from sdwan_orchestration.vendor_api.resource import VendorApiResource
from sdwan_orchestration.vendor_api.schemas import VendorHost

POLL_INTERVAL_SECONDS = 180
"""The poll cadence: a consumer sees a device's state change within a few
minutes of the vendor seeing it. A sensor counts it from the end of its last
tick, so ticks drift by the time a tick takes."""

POLL_JOB_NAME = "network_events_poll"

HOST_TAG = "host"
"""The run tag that says which vendor host a run polls, for filtering runs in
the UI."""

PARTITION_TAG = "dagster/partition"
"""The tag Dagster puts on every partitioned run, naming its partition.

The sensor counts in flight runs by it rather than by `HOST_TAG`, so a poll
launched by hand or by a backfill, which carries no `host` tag, still counts
against its host's limit. Spelled out because Dagster exports it only from a
private module.
"""

MAX_RUNS_IN_FLIGHT_PER_HOST = 2
"""How many runs of the poll job may be in flight for one host: the run still
reading a slow host, and the next tick's."""

VENDOR_HOSTS = dg.DynamicPartitionsDefinition(name="vendor_hosts")
"""One partition per host `GET /vendor/hosts` has listed, added by the sensor."""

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


class PolledHost(dg.Config):
    """The `GET /vendor/hosts` entry a run polls, as the sensor read it."""

    host: str
    devices_path: str
    device_count: int
    delay_minutes: int

    @classmethod
    def from_vendor_host(cls, entry: VendorHost) -> "PolledHost":
        return cls(
            host=entry["host"],
            devices_path=entry["devicesPath"],
            device_count=entry["deviceCount"],
            delay_minutes=entry["delayMinutes"],
        )

    def to_vendor_host(self) -> VendorHost:
        return {
            "host": self.host,
            "devicesPath": self.devices_path,
            "deviceCount": self.device_count,
            "delayMinutes": self.delay_minutes,
        }


@dg.asset(
    partitions_def=VENDOR_HOSTS,
    description=(
        "One network-events record per device of one vendor host, enriched "
        "from the stored company inventory and published as one batch."
    ),
)
def network_events_published(
    context: dg.AssetExecutionContext,
    config: PolledHost,
    company_inventory: dict,
    vendor_api: VendorApiResource,
    network_events_publisher: NetworkEventsPublisherResource,
) -> None:
    """Read the configured host once and publish its records as one batch."""
    records = NetworkEventGenerator(
        vendor_api.fetch_host_devices(config.to_vendor_host()),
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
selects."""


def _run_request(entry: VendorHost) -> dg.RunRequest:
    return dg.RunRequest(
        partition_key=entry["host"],
        tags={HOST_TAG: entry["host"]},
        run_config=dg.RunConfig(
            ops={network_events_published.op.name: PolledHost.from_vendor_host(entry)}
        ),
    )


def _runs_in_flight(instance: dg.DagsterInstance, host: str) -> int:
    return len(
        instance.get_run_records(
            dg.RunsFilter(
                job_name=POLL_JOB_NAME,
                tags={PARTITION_TAG: host},
                statuses=list(RUNS_IN_FLIGHT),
            )
        )
    )


@dg.sensor(
    name="network_events_poll_every_3_minutes",
    job=network_events_poll_job,
    minimum_interval_seconds=POLL_INTERVAL_SECONDS,
    default_status=dg.DefaultSensorStatus.RUNNING,
    description=(
        "Lists the vendor hosts every three minutes and asks for one poll run "
        "per host, skipping a host that already has its allowed runs in flight."
    ),
)
def network_events_poll_sensor(
    context: dg.SensorEvaluationContext, vendor_api: VendorApiResource
) -> dg.SensorResult:
    """One run request per listed host below its limit, or a skip saying why not.

    No run key: every tick is a new snapshot, and the in flight count already
    keeps a host from being polled more often than its limit allows.
    """
    if context.instance.get_latest_materialization_event(company_inventory.key) is None:
        return dg.SensorResult(
            skip_reason="company_inventory has not been materialized yet, so a "
            "poll run would have no inventory to load."
        )

    hosts = vendor_api.list_hosts()
    new_hosts = [
        entry["host"]
        for entry in hosts
        if not context.instance.has_dynamic_partition(VENDOR_HOSTS.name, entry["host"])
    ]
    partition_requests = (
        [VENDOR_HOSTS.build_add_request(new_hosts)] if new_hosts else []
    )

    run_requests = []
    held_back = []
    for entry in hosts:
        in_flight = _runs_in_flight(context.instance, entry["host"])
        if in_flight >= MAX_RUNS_IN_FLIGHT_PER_HOST:
            reason = (
                f"{entry['host']} has {in_flight} of its "
                f"{MAX_RUNS_IN_FLIGHT_PER_HOST} allowed runs in flight"
            )
            context.log.info(f"{reason}, so this tick does not poll it.")
            held_back.append(reason)
            continue
        run_requests.append(_run_request(entry))

    if run_requests:
        return dg.SensorResult(
            run_requests=run_requests, dynamic_partitions_requests=partition_requests
        )
    return dg.SensorResult(
        skip_reason=f"No host polled: {'; '.join(held_back) or 'no host listed'}.",
        dynamic_partitions_requests=partition_requests,
    )
