# SD-WAN outage incidents: solution report

This repository is a solution to the [SD-WAN devices monitoring pipeline exercise](data-pipeline-exercise/README.md). The brief is kept unchanged in `data-pipeline-exercise/README.md`, next to the code it describes.

## Summary

A Dagster job polls the three vendor hosts every 3 minutes, enriches each edge from the company inventory, and publishes one reading per edge to `network-events`. A Flink job reads those readings, holds a device outage for 5 minutes and a link failure for 10, and writes `OPENED` and `RESOLVED` incidents to `network-incidents`. It works: [PALM-35](https://linear.app/tackle-chop-urgent/issue/PALM-35/end-to-end-check-incidents-on-network-incidents) confirmed on a live run of `0cceb28` that the simulator's 3-minute device and 6-minute link outages open no incident, and its 8-minute, 14-minute and permanent outages do. `VENDOR_DELAY_SCALE` stayed at `1`.

What the brief asks to be sent back, and where it is:

- [x] A repository where `docker compose up --build` runs the job and the Flink change: [How to run and verify](#how-to-run-and-verify)
- [x] The notes on the choices: [Design questions](#design-questions), with detail in [The solution](#the-solution)
- [x] The commands used to see a record on `network-events` and, after the hold, an incident on `network-incidents`: [How to run and verify](#how-to-run-and-verify)
- [x] A short list of what was left unfinished: [Left unfinished](#left-unfinished)

## The problem

The domain is SD-WAN edge devices and their WAN links. A vendor reports each edge's state (`CONNECTED`, `OFFLINE` or `NEVER_ACTIVATED`) and each link's state (`STABLE` or `DISCONNECTED`) from three hosts. The hosts are slow: they answer in 1, 2 and 3 minutes, with 100, 200 and 1,000 edges. A separate company inventory adds the company, site, circuit, management status and service tier for each serial. It is expensive to call and rarely changes. The two sources don't fully agree: some vendor serials have no company row, and some company rows match no vendor edge.

Kafka, Flink, Dagster and the vendor API were given. Two pieces were unfinished:

- **Task 1. Publish enriched network state.** Load the company inventory, and every 3 minutes poll every vendor host, enrich each edge, and publish to `network-events` in a shape that lets Task 2 tell a device outage, a link failure and a healthy device or link apart.
- **Task 2. Hold the outage before opening an incident.** Replace the pass-through Flink job so `network-incidents` receives incidents, not a copy of every poll. A device outage waits 5 minutes before an incident is written, a link failure 10. A healthy reading clears a pending hold, and is only news when it ends an incident that was already published.

## The solution

```mermaid
flowchart LR
    api["Vendor + company API<br/><small>given; hosts answer in 1, 2, 3 min</small>"]
    dagster["Dagster<br/><small>poll, enrich, publish</small>"]
    events[("network-events<br/><small>Kafka; full snapshot per poll</small>")]
    flink["Flink job<br/><small>hold timers, incidents</small>"]
    incidents[("network-incidents<br/><small>Kafka; OPENED / RESOLVED</small>")]
    ui["Kafka UI / console consumer<br/><small>verification</small>"]

    api -->|"edges, inventory"| dagster
    dagster -->|"one record per edge, key = serial"| events
    events --> flink
    flink -->|"key = serial"| incidents
    incidents --> ui

    classDef built fill:#EEEDFE,stroke:#534AB7,color:#3C3489
    classDef topic fill:#E1F5EE,stroke:#0F6E56,color:#085041
    classDef given fill:#F1EFE8,stroke:#5F5E5A,color:#444441
    class dagster,flink built
    class events,incidents topic
    class api,ui given
```

Purple: built in this exercise. Green: Kafka topics. Grey: given.

### Dagster: poll, enrich, publish

The `company_inventory` asset loads `GET /company/inventory` once, materializes itself on a fresh instance, and refreshes daily. A sensor ticks every 3 minutes and starts one run per vendor host. Each host is a dynamic partition of `network_events_published`, so the hosts are polled in parallel and the 3-minute `host_3` never delays `host_1`. Each run joins the host's edges to the inventory on `serialNumber`, derives a `deviceStatus` (`HEALTHY`, `OUTAGE`, `NOT_MONITORED`) and a `linkStatus` per link (`HEALTHY`, `FAILED`, `UNKNOWN`), and publishes one record per edge to `network-events`, keyed by serial. Every record carries the vendor's snapshot time as `observedAt`. The code is in [`data-pipeline-exercise/dagster/sdwan_orchestration/`](data-pipeline-exercise/dagster/sdwan_orchestration/); the record contract is in [ADR-0001](docs/adr/0001-dagster-polling-enrichment-publishing.md).

### Flink: hold, then open or resolve

The incident job ([`NetworkIncidentsJob`](data-pipeline-exercise/flink-job/src/main/java/exercise/incidents/NetworkIncidentsJob.java)) turns each reading into one check for the device, keyed by `serialNumber`, and one check per link, keyed by `serialNumber|interface`. Each key runs the same small state machine on event time: a down check starts a hold, an up check clears it, and a hold that reaches its deadline writes an `OPENED` incident to `network-incidents`. The first up check after that writes `RESOLVED`. The `incidentId` is built from the key, the type and the time the outage started, so the same outage always gets the same ID. The rules are in [ADR-0002](docs/adr/0002-flink-incident-hold-timers.md) and [ADR-0003](docs/adr/0003-incident-identity-from-reading-time.md), and as Gherkin scenarios in [`network_incidents.feature`](docs/features/network_incidents.feature) (a written specification; the scenarios are not wired to tests).

Other diagrams: [polling sequence](docs/diagrams/02-polling-sequence.md) (two sensor ticks and the `host_3` overlap) and [incident state machine](docs/diagrams/03-incident-state-machine.md). The [design docs index](docs/README.md) lists everything.

### Layering and throughput

Both services separate framework code from business rules. In the Flink job, the hold rule and its records live in `exercise.incidents.domain` with no Flink, Kafka, or JSON dependencies. Adapters handle reading JSON, running Flink state and timers, and talking to Kafka. An ArchUnit test fails the build if the domain depends on any of them. The Dagster code follows the same pattern. Enrichment and status rules are plain Python, and the vendor API and Kafka sit behind resources. This keeps each rule readable in one place and lets it be tested without a framework or a broker. The current assumption is that this layering does not limit throughput. Throughput is bounded instead by deliberate choices made for reproducible replays, which are one partition, parallelism 1, and a watermark after every check. This has not been load tested, and a load test should be run to confirm it.

### Design consequences that are not bugs

- **Redeploys republish.** A redeploy replays the whole of `network-events` and republishes past incidents with the same `incidentId` and body. Consumers deduplicate on `incidentId` ([ADR-0002](docs/adr/0002-flink-incident-hold-timers.md#consequences), [ADR-0003](docs/adr/0003-incident-identity-from-reading-time.md#consequences)).
- **At-least-once delivery.** Delivery to `network-incidents` is at-least-once ([ADR-0002](docs/adr/0002-flink-incident-hold-timers.md#consequences)).
- **A stopped feed stops the clock.** If all polling stops, the watermark stops, and pending holds wait until readings return. There is no processing-time backstop ([ADR-0003](docs/adr/0003-incident-identity-from-reading-time.md#quiet-partitions-and-a-stopped-feed)).

## Design questions

The questions are copied from the brief. The answers are Zach's.

### Task 1. Publish enriched network state

**How you call three hosts that take 1, 2, and 3 minutes to answer, from a job that is due every 3 minutes.**

Each vendor host is a dynamic partition of the `network_events_published` asset, so each host gets its own run. Hosts are polled in parallel, so slow host polls don't delay faster polls. A sensor is used to trigger polls every 3 min. A sensor was chosen over a schedule because sensors support dynamic partitioning, which will ensure partitions are created for previously unseen hosts on future polls.

**What happens when a run is still in progress and the next tick fires.**

Runs are allowed to overlap, with a 4 min timeout for the request (expected wait for host_3 plus 1 min) and a 30 s timeout for the flush to the Kafka topic, for a max possible runtime of 4.5 min for a single host before the run is failed. With ticks every 3 min, this means a host has at most two runs in flight at once. The sensor logs when a host still has an earlier run in flight, but polls it again anyway, so no host misses a reading. Both runs publish, and each record carries the vendor's `observedAt` snapshot time, so the Flink job uses event time and drops any reading older than the last one it applied for that key.

**What you publish for a serial with no company row, and for a company row with no vendor edge.**

A vendor serial with no company row is published. The record has `inventoryMatched: false`, `company: null`, and a null `circuitId` and `carrier` on every link (`enrichment.py`, ADR-0001). We want to report it because the device's health is real whether or not the company inventory knows about it. This allows incidents to open so a decision about how to handle the device can be made.

A company row with no vendor edge is not published to `network-events`. There's no vendor state to report, so a record would only be noise for consumers (ADR-0001). There is a daily check to flag the scenario that runs for the `company_inventory` asset and raises a warning.

**Whether a tick publishes a full snapshot or only a change.**

Every tick publishes a full snapshot. That is one record for every edge on the host, changed or not, or about 1,300 records every 3 minutes (ADR-0001). The producer keeps no state between runs, and every record is a complete reading with its own `observedAt`. This makes failed, retried, or overlapping runs harmless. The next tick republishes every edge's full state, and there is nothing to lock or leave half-updated. A full snapshot also means a healthy reading arrives on every tick, even when nothing changed. That healthy reading is what clears a pending hold in Flink. Nothing orders readings on the topic, so the Flink job skips any reading that isn't newer than the last one it applied for that key. Repeated or out-of-order readings change nothing.

**What you do with `NEVER_ACTIVATED`.**

A `NEVER_ACTIVATED` edge is still published every tick, keeping its raw `edgeState` but with a derived `deviceStatus` of `NOT_MONITORED` and an empty `links` list (ADR-0001). The device was never in service, so it is neither an outage nor healthy, and publishing no links means no consumer can start a link timer for it. It stays on the topic with its company enrichment so it remains visible for inventory and audit.

**An offline edge reports its links as `DISCONNECTED`. Whether that is a device fact, a fact per link, or both.**

It's a device fact. While an edge is `OFFLINE`, each link keeps its raw `DISCONNECTED` state on the record for audit, but its derived `linkStatus` is `UNKNOWN`, not `FAILED` (ADR-0001). The device outage is the root cause, and counting its links as failures would open three incidents for one problem. When the edge is `CONNECTED`, a `DISCONNECTED` link is a real link failure, which covers the brief's cases where `GE1` drops while the device stays up.

### Task 2. Hold the outage before opening an incident

**Whether the timer uses event time or processing time, and what a late reading does.**

Hold timers use event time. The job's clock is each reading's `observedAt`, which is the vendor's snapshot time. The watermark is the newest `observedAt` minus 4 minutes, which covers overlapping `host_3` runs (ADR-0003). Processing time was built first and replaced. Every redeploy replays the topic, and a processing-time replay produced different incidents. On event time, the same topic always yields the same incidents and `incidentId`s. Each key stores the `observedAt` of the last reading it applied. A late reading that isn't newer is dropped and counted in a metric, so it can't start, clear, or open a hold. Because the watermark lags, a hold also opens when a reading at or past its deadline arrives, rather than waiting for the timer.

**What a second offline or disconnected reading does to a timer that is already running.**

A second down reading does not restart or extend the hold. The timer stays at the deadline set by the first down reading the key applied, which is `startedAt` + 5 min for a device and `startedAt` + 10 min for a link. Later down readings cannot change `startedAt`, so the `incidentId` built from it stays the same (ADR-0002). Restarting the hold on each down reading was rejected. A new down reading arrives every 3 minutes during an outage, so each one would push the deadline out again, and the hold would never run out. A later down reading can still open the incident sooner than the timer would. The watermark runs 4 minutes behind, so the timer fires late. If a down reading's `observedAt` is at or past the deadline, the hold opens as soon as that reading arrives.

**The key for a device timer and the key for a link timer.**

The device timer is keyed by `serialNumber`, for example `SIM-1-00016`. The link timer is keyed by `serialNumber|interface`, for example `SIM-1-00016|GE1` (ADR-0002). Each reading becomes one check for the device and one check per link, and each check goes to its own key. Every key has its own hold and at most one timer. This keeps the 5-minute device hold and each 10-minute link hold independent, so a failure on `GE1` does not affect `GE2` or the device.

**What `NEVER_ACTIVATED` does.**

A `NEVER_ACTIVATED` device reaches Flink as `NOT_MONITORED` with no links, so it starts no device hold and no link holds (ADR-0002). A `NOT_MONITORED` reading carries no information about the device's health. It does not clear a pending device hold, and it does not resolve an open incident. If a device goes `NOT_MONITORED` while a hold is pending, the hold and its timer keep running (ADR-0003). A device taken out of service while down therefore still opens an incident once its hold runs out, which is accepted because it was down for the full hold.

**What happens to link timers when the whole edge is offline.**

While the edge is offline, every link check is `UNKNOWN`, because the device outage covers the problem (ADR-0002). An `UNKNOWN` check drops any pending link hold and cancels its timer, so an offline edge opens one device incident and no link incidents. An `UNKNOWN` check does not resolve a link incident that was already open. That incident resolves only when the device is back and the link reads `STABLE`. If a link is still disconnected when the device recovers, a new 10-minute link hold starts from that recovery reading.

## How to run and verify

The Docker setup is unchanged from the brief, so `docker compose up --build` in `data-pipeline-exercise/` runs the Dagster job and the incident job; the only setup changes are the Flink jar name in `flink-job/Dockerfile`, the message in `submit.sh`, and the job's dependencies and build settings in `pom.xml`.

Run these from `data-pipeline-exercise/`. Readings on `network-events`, one per edge per tick (`SIM-1-00001` offline, `00016` failed `GE1`, `00019` no inventory row, `00020` never activated):

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic network-events --from-beginning \
  --timeout-ms 10000 --property print.key=true 2>/dev/null \
  | grep -E '^SIM-1-000(01|16|19|20)\s' | tail -4
```

Incidents on `network-incidents`, after the hold:

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic network-incidents --from-beginning \
  --timeout-ms 10000 --property print.key=true --property print.timestamp=true \
  --property key.separator=' | ' 2>/dev/null > incidents.log
```

Every `OPENED` incident was held exactly 300 s (device) or 600 s (link):

```bash
cut -d'|' -f3- incidents.log | jq -r 'select(.event=="OPENED")
  | [.type, ((.openedAt|fromdate) - (.startedAt|fromdate))] | @tsv' | sort | uniq -c
```

The full checks, with the expected incidents per simulator case and the redeploy comparison, are in [`docs/verification/network-events.md`](docs/verification/network-events.md) and [`docs/verification/network-incidents.md`](docs/verification/network-incidents.md).

## Assumptions

Working assumptions from [PALM-20](https://linear.app/tackle-chop-urgent/issue/PALM-20/sd-wan-outage-incidents-for-the-operations-team), open until someone confirms them:

- Unmanaged devices still raise incidents. Their management status is shown, so the team can decide whether to act.
- Measuring the hold from the vendor's "down since" time is the right reading of the 5- and 10-minute rules.
  The build does not do this: [ADR-0002](docs/adr/0002-flink-incident-hold-timers.md#alternatives-considered) measures the hold from the first down reading's `observedAt` instead, which keeps one clock and costs at most one poll interval. The open question is now whether that reading is acceptable.
- Seeing an incident twice after a system restart is acceptable for now, as long as it can be recognised as the same incident.

Each ADR lists the narrower assumptions behind its decisions: [ADR-0001](docs/adr/0001-dagster-polling-enrichment-publishing.md#assumptions), [ADR-0002](docs/adr/0002-flink-incident-hold-timers.md#assumptions).

## Left unfinished

Everything the brief asks for is built. What is left is in the ADRs' follow-ups and consequences:

- [ADR-0001 follow-ups](docs/adr/0001-dagster-polling-enrichment-publishing.md#follow-ups): a registered schema for `network-events`, and a freshness check per host.
- [ADR-0002 follow-ups](docs/adr/0002-flink-incident-hold-timers.md#follow-ups): checkpointing and savepoints on redeploy, so a redeploy stops republishing past incidents.
- [ADR-0003 consequences](docs/adr/0003-incident-identity-from-reading-time.md#consequences): the rare case where a very late `host_3` run's first down reading is dropped.

Known limits found in the final alignment review, none of them a missed requirement:

- **A failed Flink job stays failed.** Checkpointing is off and no restart strategy is set, so Flink does not restart the job after an exception. Redeploy it with `docker compose up -d --build flink-job`. Checkpointing (ADR-0002 follow-ups) fixes this.
- **Readings are samples.** A hold opens on the first reading at or past its deadline, even a healthy one. A device seen down at two polls 3 minutes apart and healthy at the next opens and resolves an incident, though the real outage may have been only a little over 3 minutes.
- **No cross-language contract test.** The producer and the incident job each test the `network-events` record against hand-written JSON. A field renamed on one side would pass both test suites. The rule that an offline device's links are `UNKNOWN` is also applied on both sides.
