# ADR-0002: Flink incident hold timers

- **Status:** Accepted
- **Date:** 2026-12-04
- **Amended by:** [ADR-0003](0003-incident-identity-from-reading-time.md), on event time, reading order, `openedAt` and `NOT_MONITORED`

The `network-incidents` job holds each device for 5 minutes and each link for 10 before it opens an incident. The hold is measured in reading time (`observedAt`), from the first down reading the job applies. A healthy reading ends the hold, or resolves the incident. Only incidents are written to `network-incidents`.

## Context

- **Input.** `network-events` carries one JSON record per edge per poll, keyed by `serialNumber`. Every poll publishes every edge, healthy or not. The job reads `observedAt`, `deviceStatus` (`HEALTHY`, `OUTAGE`, `NOT_MONITORED`), and per link `interface` and `linkStatus` (`HEALTHY`, `FAILED`, or `UNKNOWN` while the device is offline). A `NEVER_ACTIVATED` edge is published as `NOT_MONITORED` with no links.
- **Hold rules.** A device outage must last 5 min before an incident, and a link failure 10 min. The first healthy reading after an incident resolves it.
- **Coarse readings.** A Dagster sensor polls each host about every 3 min ([ADR-0001](0001-dagster-polling-enrichment-publishing.md)). Overlapping `host_3` runs are not limited, so readings for one serial can arrive slightly out of order.
- **Simulator.** Device outages last 3 min (no incident expected), 8 min (incident) or forever. Link outages last 6 min (no incident), 14 min (incident) or forever.
- **Given setup.** Flink 1.20, parallelism 1, no checkpointing, `network-events` has one partition, and the source starts from `OffsetsInitializer.earliest()`. `submit.sh` cancels the running job without a savepoint, so every redeploy replays the whole topic.

## Decision

### Keys

`Check.of` turns each reading into one check for the device and one per link. The job keys checks by `Check.key()`: the serial for a device, `serial|interface` for a link (for example `SIM-1-00016|GE1`). Each key has one hold and at most one timer.

While the device is not `HEALTHY`, every link's check is unknown. The device's own hold covers the outage, so an offline edge opens one device incident, not one per link.

### Event time

Hold timers run on event time ([ADR-0003](0003-incident-identity-from-reading-time.md#event-time-or-processing-time) records why). `ReadingTimeWatermarks` uses each check's `observedAt` as its timestamp. The watermark is the newest `observedAt` minus 4 minutes, moved after every record.

### The hold

- **Start.** The first down check the key applies starts a pending hold. Its `observedAt` is the incident's `startedAt`. Later down checks don't restart or extend it.
- **Deadline.** `startedAt` + 5 min for a device, + 10 min for a link. The vendor's down-since times (`edgeStateTime`, `lastActive`) are not used.
- **Open.** A pending hold opens when its event-time timer fires, or when a reading for the key at or past the deadline is applied, whichever comes first. `openedAt` is the deadline either way. The reading is then applied to the open incident, so one healthy reading can publish `OPENED` and then `RESOLVED`.
- **End.** A healthy check ends a pending hold silently, or resolves an open incident. `resolvedAt` is that check's `observedAt`.
- **Stale readings.** A check not newer than the key's `lastObservedAt` is dropped and counted in the `staleChecksDropped` metric ([ADR-0003](0003-incident-identity-from-reading-time.md#a-reading-older-than-the-newest-one-applied)).
- **Unknown and not monitored.** A link's `UNKNOWN` check drops a pending hold. A device's `NOT_MONITORED` check keeps a pending hold and its timer ([ADR-0003](0003-incident-identity-from-reading-time.md#not_monitored-and-pending-holds)). Neither resolves an open incident. A never-activated device starts no hold, and is never taken as a recovery.

[Diagram 03](../diagrams/03-incident-state-machine.md) shows the states, and [ADR-0003](0003-incident-identity-from-reading-time.md#state-machine) has the full table.

### Layering

- **`exercise.incidents.domain`** holds the rule and the records, with no Flink, Kafka or Jackson. `IncidentRule.onCheck` and `onTimer` take a key's `KeyState` and return a `Decision`: the resulting state, the incidents to publish, and a `TimerInstruction` (start, cancel or keep).
- **`adapters/json`** reads `network-events` records into a `Reading` and writes incident JSON.
- **`adapters/flink`** carries the decisions out. `IncidentHoldFunction` stores the key state, registers or deletes the timer, emits the incidents and counts stale checks.
- **`adapters/kafka`** holds the source and the sink. `NetworkIncidentsJob` wires them together.

`ArchitectureTest` (ArchUnit) fails the build if the domain depends on Flink, Kafka, Jackson, SLF4J or an adapter.

### Incident records

Records on `network-incidents` use Kafka key `serialNumber`:

| Field | Meaning |
| --- | --- |
| `incidentId` | Key, type and `startedAt` epoch second, e.g. `SIM-1-00016\|GE1:LINK_FAILURE:1796708620`. The same on every run. |
| `event` | `OPENED` or `RESOLVED` |
| `type` | `DEVICE_OUTAGE` or `LINK_FAILURE` |
| `serialNumber`, `interface` | `interface` is null for a device incident |
| `startedAt` | `observedAt` of the down check that started the hold |
| `openedAt` | On `OPENED`: the deadline, `startedAt` + hold |
| `resolvedAt`, `durationSeconds` | On `RESOLVED`: `observedAt` of the healthy check, and the time since `startedAt` |
| `company` | Copied from the triggering reading; null for a serial with no inventory row |

## Alternatives considered

| Alternative | Why rejected |
| --- | --- |
| Processing-time timers | Built first (PR #14), then replaced. A replay gives different incidents; see [ADR-0003](0003-incident-identity-from-reading-time.md#alternatives-considered). |
| Deadline from the vendor's down-since time (`edgeStateTime`, `lastActive`) | Proposed first, not built. It needs a fallback when the field is missing and a second clock beside `observedAt`. Measuring from the first down reading keeps every time in one clock, and costs at most one poll interval. |
| Open only when the timer fires | The watermark runs 4 min behind, so a healthy reading would often cancel a hold that had already run out. |
| Restart the hold on each down reading | The hold would never elapse during a steady outage. |
| Flink CEP or session windows | Heavier, and they express cancel-on-healthy and device-over-link less clearly than explicit state. |

## Consequences

- **Correctness.** The simulator's 3-min device and 6-min link outages open nothing. Its 8-min, 14-min and permanent outages open incidents. [PALM-35](https://linear.app/tackle-chop-urgent/issue/PALM-35) confirmed this on a live run of `0cceb28` (PR #17), on 2026-12-08.
- **Latency.** In the live run the next reading opened every incident; the timer never had to. With polls 3 min apart, that reading comes about 1 min after `openedAt` for a device (+6 min after `startedAt`) and 2 min for a link (+12 min). The timer only opens an incident when the key's own readings stop, 4 to 7 min after the deadline.
- **Replays.** A redeploy replays the whole topic. Past outages open and resolve again with their original times, and the same `incidentId` and body. Consumers deduplicate on `incidentId`.
- **Duplicates.** The sink is at-least-once, and every redeploy republishes past incidents.
- **Stalls.** If all polling stops, the watermark stops, and nothing opens until readings return.

## Follow-ups

- [ ] Turn on checkpointing, and use `flink stop --savepointPath` in `submit.sh`
- [ ] Read from committed offsets, falling back to earliest
- [ ] Use an exactly-once Kafka sink with transactions

## Assumptions

- [ ] `Unmanaged` devices still open incidents. `managementStatus` is carried in `company` so consumers can filter.
- [ ] A link incident open when its device goes offline stays open until the link is seen healthy.
- [ ] Republished incidents after a redeploy are acceptable until checkpointing is in place.
