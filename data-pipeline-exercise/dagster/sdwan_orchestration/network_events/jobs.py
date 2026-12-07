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

Every tick polls every listed host, whether or not the host's previous run
has finished, so a slow host never delays a reading of its own or another
host. The vendor call's 240 s timeout and the publisher's 30 s flush already
bound a run to about four and a half minutes, so a host has at most two runs
in flight. Each run records how long it took as `poll_seconds` metadata, and
the sensor logs each host it polls while an earlier run of that host is still
in flight. There is no check on the duration: `host_3` takes the full three
minutes by design, so a warning would fire on every one of its runs and say
nothing.

Each tick tags all of its run requests with the same `poll_tick` value, so one
tick's three runs are one filter away from each other in the UI even though
they are separate runs with no run key. The `company_inventory` check in
`network_events.inventory_check` reads that tag to learn which hosts the latest
tick listed.

Each run also stores its host's serial numbers as the host's partition of
`vendor_host_serials`, a second output of the same op, so that check compares
the inventory with every host's devices without calling the vendor API. The
devices are already in hand: storing their serials adds no call and changes no
record.

This module must not use `from __future__ import annotations`. Dagster 1.13
compares the `context` annotation with its context classes without resolving
it, so a string annotation fails at import with "Cannot annotate `context`
parameter with type dg.AssetExecutionContext".
"""

from datetime import datetime, timezone
from time import monotonic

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

TICK_TAG = "poll_tick"
"""The run tag that says which tick asked for a run: the tick's UTC time, to
the second, as ISO-8601.

Every run request of one sensor evaluation carries the same value, so the Runs
page shows one tick's runs together under `poll_tick=2026-12-07T05:04:27+00:00`.
A run key would not do this: the runs of one tick are one per host, and a key
is per run.
"""

PARTITION_TAG = "dagster/partition"
"""The tag Dagster puts on every partitioned run, naming its partition.

The sensor finds a host's runs in flight by it rather than by `HOST_TAG`, so a
poll launched by hand or by a backfill, which carries no `host` tag, is found
too. Spelled out because Dagster exports it only from a private module.
"""

PUBLISHED_ASSET = "network_events_published"
"""The asset a poll run materializes by publishing its host's records."""

SERIALS_ASSET = "vendor_host_serials"
"""The asset a poll run stores its host's serial numbers in, one partition per
host, through the IO manager."""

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
published whatever it was going to publish."""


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


@dg.multi_asset(
    name="network_events_published",
    partitions_def=VENDOR_HOSTS,
    outs={
        PUBLISHED_ASSET: dg.AssetOut(
            dagster_type=dg.Nothing,
            description=(
                "One network-events record per device of one vendor host, "
                "enriched from the stored company inventory and published as "
                "one batch."
            ),
        ),
        SERIALS_ASSET: dg.AssetOut(
            dagster_type=list,
            description=(
                "The serial numbers of one vendor host's devices, as its latest "
                "poll run read them, so the company_inventory check needs no "
                "vendor call."
            ),
        ),
    },
)
def network_events_published(
    context: dg.AssetExecutionContext,
    config: PolledHost,
    company_inventory: dict,
    vendor_api: VendorApiResource,
    network_events_publisher: NetworkEventsPublisherResource,
) -> tuple[dg.MaterializeResult, dg.MaterializeResult]:
    """Read the configured host once, publish its records as one batch, and
    hand back its serials for the IO manager to store.

    The serials are stored after the batch is published and after
    `poll_seconds` is measured, so storing them changes neither. A run whose
    publish fails stores no serials, and the host keeps the ones its last
    successful run stored.
    """
    started = monotonic()
    devices = vendor_api.fetch_host_devices(config.to_vendor_host())
    records = NetworkEventGenerator(
        devices,
        company_inventory,
        run_id=context.run.run_id,
    )
    network_events_publisher.publish(records)
    seconds = round(monotonic() - started, 1)
    serials = sorted(edge["serialNumber"] for edge in devices["edges"])
    return (
        dg.MaterializeResult(
            asset_key=PUBLISHED_ASSET,
            metadata={"records": len(records), "poll_seconds": seconds},
        ),
        dg.MaterializeResult(
            asset_key=SERIALS_ASSET,
            value=serials,
            metadata={"serials": len(serials)},
        ),
    )


network_events_poll_job = dg.define_asset_job(
    name=POLL_JOB_NAME,
    selection=dg.AssetSelection.assets(network_events_published),
    description="Polls one vendor host and publishes its devices' readings.",
)
"""One poll of one host. The job takes its partitions from the asset it
selects."""


def _now() -> datetime:
    """The clock the sensor reads, in one place so a test replaces it.

    Patched rather than injected: Dagster builds the sensor's arguments itself,
    and reading the clock is not worth a resource of its own.
    """
    return datetime.now(timezone.utc)


def tick_tag_value(moment: datetime) -> str:
    """`moment` as the `poll_tick` tag reads it: UTC, ISO-8601, to the second.

    Seconds are enough to tell two ticks apart, since ticks are three minutes
    apart, and they keep the value short enough to read in a filter.
    """
    return moment.astimezone(timezone.utc).isoformat(timespec="seconds")


def _run_request(entry: VendorHost, tick: str) -> dg.RunRequest:
    return dg.RunRequest(
        partition_key=entry["host"],
        tags={HOST_TAG: entry["host"], TICK_TAG: tick},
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
        "per host."
    ),
)
def network_events_poll_sensor(
    context: dg.SensorEvaluationContext, vendor_api: VendorApiResource
) -> dg.SensorResult:
    """One run request per listed host, or a skip saying why there is none.

    No run key: every tick is a new snapshot of every host. The tick's own
    runs share one `poll_tick` tag instead, read from the clock once per
    evaluation.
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

    for entry in hosts:
        in_flight = _runs_in_flight(context.instance, entry["host"])
        if in_flight:
            context.log.info(
                f"{entry['host']} still has {in_flight} earlier run(s) in "
                "flight; polling it again."
            )

    if not hosts:
        return dg.SensorResult(skip_reason="GET /vendor/hosts listed no host.")
    tick = tick_tag_value(_now())
    return dg.SensorResult(
        run_requests=[_run_request(entry, tick) for entry in hosts],
        dynamic_partitions_requests=partition_requests,
    )
