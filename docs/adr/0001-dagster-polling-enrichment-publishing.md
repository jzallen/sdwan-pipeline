# ADR-0001: Dagster polling, enrichment and publishing

- **Status:** Accepted
- **Date:** 2026-12-04

Dagster polls each vendor host in its own run every 3 minutes, enriches each edge from a cached inventory asset, and publishes a full snapshot of every edge to the `network-events` Kafka topic.

## Context

- **Slow hosts.** `host_1`, `host_2` and `host_3` answer after 1, 2 and 3 minutes, with 100, 200 and 1,000 edges. Polling them one after another takes 6 minutes.
- **Cadence.** The job is due every 3 minutes, so a single run that waits on all hosts always overlaps the next tick.
- **Inventory.** `GET /company/inventory` is to be treated as expensive and rarely changing. It covers 1,295 vendor serials plus 5 `COMPANY-ONLY-*` rows, and it lacks index 19 on each host.
- **Downstream need.** A stream processor reads `network-events` and opens an incident when a device or link stays down past a hold period. It must be able to tell a device outage, a link failure and a healthy device or link apart, and it needs healthy readings to cancel its pending timers.
- **Given setup.** Runs execute in the daemon container. `requests` and `confluent-kafka` are installed. Kafka has one partition per topic.

## Decision

Each subsection answers one design question.

### How we call three hosts that take 1, 2 and 3 minutes, from a job due every 3 minutes

Each host is polled in a separate run. The `network_events_poll` job materializes `network_events_published`, an asset with one dynamic partition per vendor host (`vendor_hosts`). A sensor, `network_events_poll_every_3_minutes`, ticks every 3 minutes (`minimum_interval_seconds=180`). On each tick it:

1. Calls `GET /vendor/hosts` once.
2. Adds any host it hasn't seen yet as a partition.
3. Requests one run per listed host. The host's entry goes into the run config, so the run polls exactly that host and never calls `GET /vendor/hosts` itself.

A sensor is used rather than a schedule because only a sensor can add dynamic partitions. A sensor counts its interval from the end of its last tick, so ticks drift by the time a tick takes.

A slow host never delays a fast one, and each host's edges are published as soon as they arrive. The HTTP timeout is 240 s, above the longest 3-minute wait. Inside a run, the host's response is fetched once, enriched, then produced as one flushed batch. Records are built one at a time as the publisher draws them, so a host's records are never all held in memory.

The sensor skips a tick, with a skip reason, in only two cases: `company_inventory` hasn't been materialized yet, so a run would have no inventory to load, or `GET /vendor/hosts` listed no host.

Every run carries two tags:

- `host`: the host it polls, for filtering runs in the UI.
- `poll_tick`: the tick's UTC time to the second, for example `2026-12-07T05:04:27+00:00`. Each run of one tick has the same value, so the Runs page shows a tick's runs together. Runs have no run key, because every tick is a new snapshot of every host.

Each run records `records` and `poll_seconds` as materialization metadata. There is no check on run time: `host_3` takes the full 3 minutes by design, so a time warning would fire on every one of its runs.

### What happens when a run is still in progress and the next tick fires

Every tick polls every listed host, whether or not that host's previous run has finished. Nothing limits how many runs a host can have at once, and no run is skipped or queued for overlapping. The timeouts already bound each run: 240 s for the vendor call plus 30 s for the Kafka flush, about 4.5 minutes in all. So at the 3-minute cadence a host has at most two runs going at once. `host_1` and `host_2` finish within 3 minutes and don't overlap. `host_3` takes the full 3 minutes and briefly overlaps its next run.

When the sensor requests a run for a host that still has an earlier run going, it logs how many are still going. It finds them by the `dagster/partition` tag rather than `host`, so it also counts runs launched by hand or by a backfill.

The overlap is allowed for two reasons. Each record is a complete statement of one edge's state, so no record depends on another. And every record carries `observedAt` as a field in its JSON body, so a consumer can put two records for the same serial in order, whichever run published first.

Skipping a tick to avoid overlap would stall the host that most needs fresh readings. Queuing the run would publish a snapshot that is stale before it starts.

### What we publish for a serial with no company row, and for a company row with no vendor edge

- **Vendor serial with no company row (index 19 on each host):** published with `inventoryMatched: false` and `company: null`. The device's health is still real, and a consumer can still open incidents for it.
- **Company row with no vendor edge (`COMPANY-ONLY-*`):** not published to `network-events`, because there is no state to report. A daily Dagster check flags these rows instead.
  - Each poll run already fetches its host's devices, so it also stores their serial numbers as that host's partition of a `vendor_serials_by_host` asset, through the IO manager. This adds no vendor call and changes no record, publish or run time.
  - A separate job, `company_inventory_coverage`, runs at 00:30 UTC, after the inventory refresh. It runs a warning-severity check on `company_inventory` that lists the serials of inventory rows no host reports, and their count. It reads the stored inventory and the stored serials. Its only vendor call is `GET /vendor/hosts`, which answers at once. It never fetches a host's devices and does not call `GET /company/inventory`.
  - The check compares only against the hosts `GET /vendor/hosts` lists when it runs. A dropped host keeps its old partition and serials, so the check doesn't compare against every partition.
  - It runs in neither the poll runs nor the inventory refresh, because a warning every 3 minutes about the same rows would be noise.

### Whether a tick publishes a full snapshot or only a change

Every tick publishes a full snapshot: one record for every edge on the host, changed or not. Volume is about 1,300 records every 3 minutes, which is trivial.

The producer keeps no state between runs. It stores no cursor and no "last known state" per edge. That is what makes re-runs and overlapping runs harmless:

- **A failed run loses nothing permanently.** The next run publishes every edge's full state again, so the gap closes within one tick. With change-only publishing, a lost "went offline" record would never be sent again.
- **A retried run can't corrupt anything.** It polls the vendor again and publishes a newer reading. There is no stored state it could leave half-updated.
- **Two runs at once can't conflict.** They share nothing, so there is nothing to lock. Each publishes its own readings with its own `observedAt`.
- **Repeated readings carry no new meaning.** A second "offline" record for a device repeats a fact the consumer already has. A consumer that orders by `observedAt` and ignores a reading older than the last one it applied gets the same result however many times a run repeats.
- **Healthy readings always arrive.** A consumer waiting to cancel a timer sees "healthy" on the next tick even when nothing changed.

### What we do with `NEVER_ACTIVATED`

It's published with `deviceStatus: NOT_MONITORED` and an empty `links` list. It is neither an outage nor healthy, so a consumer should start no outage timer for it. It stays visible on the topic for inventory and audit.

### Whether an offline edge's `DISCONNECTED` links are a device fact, a per-link fact, or both

It's a device fact. While `edgeState` is `OFFLINE`, each link keeps its raw `state` for audit, but its derived `linkStatus` is `UNKNOWN`, not `FAILED`. The device outage is the root cause. Counting its links as failures would open three incidents for one problem.

### Other decisions

- **Inventory asset.** `company_inventory` is a Dagster asset, materialized when missing, then daily or by hand. It stores the inventory rows unchanged, keyed by serial number. Polling runs load it from the IO manager and never call the API.
- **Event time.** `observedAt` is a field in each record's JSON body, copied from the vendor response. The vendor sets it after its wait, so it is the time the snapshot was taken, not the time the run started. It is not Kafka or consumer metadata: a consumer has to read it from the body to use it as the record's event time.
- **Producer settings.** `acks=all`, idempotence on, Kafka key = `serialNumber`, and one flush per host batch.
- **Testability.** Enrichment and status derivation are pure functions, unit-tested apart from Dagster.

## Record contract on `network-events`

There is one JSON record per edge per poll, and the Kafka key is `serialNumber`. The device and its links travel together, so a consumer sees them in the same reading.

| Field | Type | Meaning |
| --- | --- | --- |
| `schemaVersion` | int | `1` |
| `serialNumber` | string | Join key and Kafka key |
| `host` | string | `host_1` … `host_3` |
| `observedAt` | ISO-8601 UTC | Vendor's snapshot time. Consumers use it as event time |
| `edgeState` | string | Raw: `CONNECTED`, `OFFLINE`, `NEVER_ACTIVATED` |
| `edgeStateTime` | ISO-8601 UTC | Vendor's time of the last state change |
| `deviceStatus` | string | Derived: `HEALTHY`, `OUTAGE`, `NOT_MONITORED` |
| `links[].interface` | string | `GE1`, `GE2` |
| `links[].state` | string | Raw: `STABLE`, `DISCONNECTED` |
| `links[].lastActive` | ISO-8601 UTC | Vendor's last-active time |
| `links[].linkStatus` | string | Derived: `HEALTHY`, `FAILED`, `UNKNOWN` (device offline) |
| `links[].circuitId`, `carrier` | string or null | From inventory |
| `inventoryMatched` | bool | `false` when the serial has no company row |
| `company` | object or null | Company, site, city, region, `utcOffsetHours`, `managementStatus`, `serviceTier` |
| `runId` | string | Dagster run, for tracing |

New fields can be added at any time. Removing a field or changing what it means requires a new `schemaVersion`.

## Alternatives considered

| Alternative | Why rejected |
| --- | --- |
| One run polls hosts one after another | Takes 6 min, twice the cadence, so every tick overlaps. |
| One run polls all hosts in parallel, and overlapping ticks are skipped | Each host gets polled every 6 min. A 3-min outage can fall between polls, and hold timing gets too coarse. |
| One run polls all hosts, and overlapping ticks queue | The backlog grows without limit, and queued snapshots are stale by the time they run. |
| A 3-minute schedule instead of a sensor | A schedule can't add dynamic partitions, so the hosts would have to be fixed in code rather than read from `GET /vendor/hosts`. |
| Limit runs per host and skip a tick that would go over the limit | The timeouts already cap a host at two runs at once, and overlapping runs are harmless. A skipped `host_3` tick would delay its next reading by a full interval. |
| Warn when a poll takes longer than the interval | `host_3` takes the full 3 minutes by design, so the warning would fire on every one of its runs. |
| Publish only changes | Needs state in Dagster. Consumers lose the healthy readings that cancel pending timers. A lost message means a missed state change. |
| Separate device and link records | Their order across records is not guaranteed, so a link timer could start before the device-offline record arrives. |
| Fetch inventory on every run | Inventory must be treated as expensive to call and rarely changing. Fetching it every run adds cost for no gain. |
| Publish `COMPANY-ONLY-*` rows as events | They have no vendor state, so they'd be noise to consumers. |
| Flag `COMPANY-ONLY-*` rows in the poll sensor | `GET /vendor/hosts` lists hosts, not serials, so the sensor has nothing to compare with the inventory. |
| Flag `COMPANY-ONLY-*` rows in each poll run | A run sees only its own host's devices, and a warning on every poll is noise. |
| A check that fetches every host's devices itself | Repeats about 3 minutes of vendor calls that the poll runs already make. |
| A Flink job joining a `company-inventory` topic with `network-events` | Needs a new topic and a stream job. The serials the poll runs already fetch are enough for a daily Dagster check. |

## Consequences

- **Freshness.** Each host is read about every 3 minutes. Data from `host_1` lands about 1 minute after a tick.
- **Safety.** Runs can fail, be retried or overlap without harm, because the producer keeps no state and every record is a complete reading. In return, consumers must order readings by `observedAt` and expect two `host_3` snapshots close together.
- **Volume.** About 1,300 records every 3 minutes, mostly unchanged. This is fine here, but would need change filtering or compaction at real scale.
- **Inventory freshness.** Inventory can be up to a day stale. That's acceptable because inventory is stated not to change.

## Follow-ups

- [ ] Retry with backoff on a vendor 5xx or timeout, still inside the 3-minute window
- [ ] Register a schema (Avro or JSON Schema) for `network-events`
- [x] Flag inventory rows no vendor host reports, with the daily `company_inventory` check (see the `COMPANY-ONLY-*` decision above)
- [ ] Add a freshness check that alerts when a host hasn't published for more than 2 ticks

## Assumptions

- [ ] Polling each host about every 3 minutes meets the "job runs every 3 minutes" requirement.
- [ ] Two overlapping `host_3` runs are acceptable load on the vendor.
- [ ] `VENDOR_DELAY_SCALE` is lowered only while developing. The final run and design use scale 1.
