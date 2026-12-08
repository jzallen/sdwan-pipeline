# ADR-0002: Flink incident hold timers

- **Status:** Proposed
- **Date:** 2026-12-04
- **Amended by:** [ADR-0003](0003-incident-identity-from-reading-time.md), on the triggering check, late readings, `openedAt` and `NOT_MONITORED`

One keyed function per edge serial holds the device and link state machines on event time, using the vendor's down-since time for deadlines. It opens an incident when a reading shows the outage has outlasted the hold, with an event-time timer as the backstop.

## Context

- **Input.** The `network-events` Kafka topic carries one JSON record per edge per poll, keyed by `serialNumber`. Every poll publishes every edge, healthy or not. The fields used here are all in the JSON body: `observedAt` (when the vendor took the snapshot), `deviceStatus` (`HEALTHY`, `OUTAGE`, `NOT_MONITORED`), `edgeStateTime` (when the device last changed state), and per link `interface`, `linkStatus` (`HEALTHY`, `FAILED`, or `UNKNOWN` while the device is offline) and `lastActive`.
- **Hold rules.** A device outage must last 5 min before an incident, and a link failure 10 min. A healthy reading cancels a pending timer. The first healthy reading after a published incident is itself emitted.
- **Coarse readings.** Each host is read about every 3 min, and `host_3` runs can overlap. Readings for one serial can arrive up to about 3 min apart and slightly out of order.
- **Simulator.** Device outages last 3 min (no incident expected), 8 min (incident) or forever. Link outages last 6 min (no incident), 14 min (incident) or forever.
- **Given setup.** Flink 1.20, parallelism 1, no checkpointing, source from `OffsetsInitializer.earliest()`. `submit.sh` cancels the job without a savepoint, so every redeploy replays the whole topic.

## Decision

Each subsection answers one design question.

### Event time or processing time, and what a late reading does

Timers use **event time**. `observedAt` is a field in each record's JSON body, not Flink or Kafka metadata. A timestamp assigner in the job's watermark strategy parses it and sets it as the record's event timestamp. The watermark trails the newest `observedAt` seen by 4 minutes. That covers overlapping `host_3` runs, and it is longer than the 3-minute gap between one edge's readings.

- **Deadline.** The deadline is `edgeStateTime + hold`, or for a link `lastActive + hold`. If those timestamps are missing, it falls back to the first bad reading's `observedAt`. This uses the vendor's own down-since time, so the 3-minute polling gap doesn't eat into the hold.
- **Open on evidence, not only on the timer.** An event-time timer fires only once the watermark passes the deadline, and the watermark runs 4 minutes behind. So each reading is also checked against the deadline directly:
  - A bad reading with `observedAt` at or past the deadline opens the incident immediately.
  - A healthy reading cancels the pending timer. If the reading says the device recovered at or after the deadline (`edgeStateTime` on a `CONNECTED` edge), the outage outlasted the hold, so `OPENED` and then `RESOLVED` are emitted. If it recovered before the deadline, nothing is emitted. Links report no recovery time, so a healthy link reading always cancels silently.
  - The timer remains as the backstop for when an edge's own readings stop arriving.
- **Example.** A device goes down at 10:00, so its deadline is 10:05. Offline readings arrive at 10:02 and 10:05, and a healthy reading at 10:08. The 10:05 reading opens the incident. The timer alone would have missed it: at 10:08 the watermark is only 10:04, so the timer has not fired when the healthy reading cancels it.
- **Late reading.** Each key stores the `observedAt` of the last reading it applied. A reading older than that is dropped and counted in a metric. It neither starts nor clears a timer, so a stale snapshot can't undo a newer one. Because this is a `KeyedProcessFunction`, not a window, nothing is lost just for arriving after the watermark.
- **Why not processing time.** A processing-time timer counts wall-clock time on the Flink worker, starting when Flink reads a record. That measures how the data was delivered, not how long the device was down:
  - **The hold starts late.** The first offline reading reaches Flink up to 3 minutes after the device went down. A 5-minute hold then means 5 to 8 minutes of real outage, varying with poll timing.
  - **A replay erases past incidents.** On every redeploy the job re-reads the topic from the start, and hours of readings pass in seconds. An offline reading and the healthy reading that followed it 8 minutes later arrive milliseconds apart. No timer reaches 5 minutes, so that incident is never rebuilt.
  - **Results can't be repeated.** The same topic gives different incidents depending on when and how fast it is read, so the logic can't be tested deterministically.

  Event time reads the timestamps in the data, so the same input always gives the same incidents.

### What a second offline or disconnected reading does to a running timer

Nothing. The first bad reading sets the deadline, and later bad readings only update `lastObservedAt`. They never restart or extend the timer. Once an incident is open, more bad readings emit nothing, so there is never a duplicate `OPENED`.

### The key for a device timer and the key for a link timer

The stream is keyed by `serialNumber`.

- **Device timer:** logical key `serialNumber`, stored in `ValueState<DeviceState>`.
- **Link timer:** logical key `serialNumber|interface` (for example `SIM-1-00010|GE1`), stored in a `MapState<interface, LinkState>` under the same serial.

Links share the device's key so link logic can see device state, which the next two answers depend on. Flink keeps only one timer per key per timestamp, so `onTimer` checks every pending deadline that has expired rather than assuming which one fired.

### What `NEVER_ACTIVATED` does

It's treated as `NOT_MONITORED`. It starts no timer and emits nothing. If a pending device or link timer exists, it's cancelled without output. If an incident is open, it stays open until a `CONNECTED` reading resolves it, because a decommissioned device isn't a recovery.

### What happens to link timers when the whole edge is offline

The device outage is the root cause. While `deviceStatus` is `OUTAGE`:

- Pending link timers are cancelled without output.
- No new link timers start, because a link's `UNKNOWN` status is ignored.
- A link incident that was already open stays open, so it isn't falsely resolved.

When the device returns to `HEALTHY`, link state is evaluated fresh from that reading. A link still `DISCONNECTED` starts a new 10-minute hold, counted from no earlier than the device's recovery.

## State machine and incident contract

The same machine runs for the device (5-min hold) and for each link (10-min hold).

| From | Reading | To | Emits |
| --- | --- | --- | --- |
| Healthy | Bad | Pending (deadline set) | Nothing |
| Pending | Bad, before deadline | Pending (deadline unchanged) | Nothing |
| Pending | Bad, at or past deadline | Open | `OPENED` |
| Pending | Timer fires | Open | `OPENED` |
| Pending | Healthy, recovered before deadline or recovery time unknown | Healthy | Nothing |
| Pending | Healthy, recovered at or past deadline | Healthy | `OPENED`, then `RESOLVED` |
| Open | Bad | Open | Nothing |
| Open | Healthy | Healthy | `RESOLVED` |
| Any link state | Device goes offline | Pending link is cancelled; open link stays open | Nothing |
| Any | `NOT_MONITORED` | Pending is cancelled; open stays open | Nothing |

Incident records on `network-incidents` use Kafka key `serialNumber`:

| Field | Meaning |
| --- | --- |
| `incidentId` | Logical key, type and start epoch, e.g. `SIM-1-00010\|GE1:LINK_FAILURE:1764850000`. Stable across replays. |
| `event` | `OPENED` or `RESOLVED` |
| `type` | `DEVICE_OUTAGE` or `LINK_FAILURE` |
| `serialNumber`, `interface` | `interface` is null for a device incident |
| `startedAt` | Vendor's down-since time |
| `openedAt` / `resolvedAt` | `observedAt` of the reading or timer that triggered it |
| `durationSeconds` | On `RESOLVED` |
| `company` | Copied from the triggering reading, which may be null |

## Alternatives considered

| Alternative | Why rejected |
| --- | --- |
| Processing-time timers | Wall-clock timers measure when Flink read a record, not when the device went down. A redeploy re-reads the topic in seconds, so the offline and healthy readings of a past 8-min outage arrive milliseconds apart and its incident is never rebuilt. In live running the hold starts up to 3 min late. The same topic gives different incidents on each run. |
| Hold measured from the first bad reading only | With readings 3 min apart, an 8-min outage can be cleared before 5 min have passed since it was first seen. Real incidents get lost. |
| Timer fires only when the watermark passes | The watermark runs 4 min behind the newest reading, so the timer fires late. Example: down at 10:00 (deadline 10:05), offline readings at 10:02 and 10:05, healthy at 10:08. At 10:08 the watermark is 10:04, so the timer has not fired. The healthy reading cancels it, and an 8-min outage produces no incident. |
| Separate keyed streams for devices and links | The link logic can't see device state, so it can't suppress link timers while the edge is offline. |
| Restart the timer on each bad reading | The hold would never elapse during a steady outage. |
| Flink CEP or session windows | Heavier, and they express cancel-on-healthy and the device-suppresses-link rule less clearly than explicit state. |

## Consequences

- **Correctness.** The simulator's 3-min device and 6-min link outages open nothing. Its 8-min, 14-min and permanent outages open incidents.
- **Latency.** The deadline is the down-since time plus the hold: a device down at 10:00 has a 10:05 deadline. The incident is written at whichever of these comes first:
  - **The edge's next offline reading at or after the deadline.** Readings come about every 3 min, so this is 0 to 3 min after the deadline (10:05 to 10:08). This is the normal case.
  - **The timer.** It fires once a reading from any host has an `observedAt` 4 min past the deadline, which is about 4 to 6 min after the deadline (10:09 to 10:11). It only comes first when the edge's own host has stopped reporting.
- **Stalls.** If all polling stops, the watermark stops and pending timers never fire. Production would need an idle source timeout or a processing-time backstop.
- **Duplicates.** Because the job replays from `earliest()` without checkpoints, a redeploy sends incidents again. Consumers deduplicate on `incidentId`, which stays stable across replays.

## Follow-ups

- [ ] Turn on checkpointing, and use `flink stop --savepointPath` in `submit.sh`
- [ ] Read from committed offsets, falling back to earliest
- [ ] Use an exactly-once Kafka sink with transactions
- [ ] Add operator tests with `KeyedOneInputStreamOperatorTestHarness`

## Assumptions

- [ ] The hold counts from the vendor's down-since time (`edgeStateTime`, `lastActive`), not from our first reading.
- [ ] `Unmanaged` devices still open incidents. `managementStatus` is carried on the incident so consumers can filter.
- [ ] A link incident open when its device goes offline stays open until the link is seen healthy.
- [ ] Duplicate incidents after a redeploy are acceptable until checkpointing is in place.
