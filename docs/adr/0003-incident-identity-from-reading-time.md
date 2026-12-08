# ADR-0003: Incident identity from reading time

- **Status:** Accepted
- **Date:** 2026-12-08

The incident job runs its hold timers on event time, with a watermark that moves forward after every record. Each key drops readings that are not newer than the last one it applied. A pending hold also opens when one of its key's readings shows the deadline has passed. As a result, the same topic always gives the same incidents, with the same `incidentId` and the same body, however fast or often it is read.

## Context

- **Incident ID.** `incidentId` is the key, the type and `startedAt`. `startedAt` is the `observedAt` of the hold's triggering check. Consumers deduplicate on `incidentId`, so the same outage must always get the same triggering check.
- **What the job does today.** The triggering check is the first down check the job processes for a key. Hold timers run on processing time, and `openedAt` is the time the timer fires. There is no check on reading order.
- **Restarts.** The job restarts from the earliest offset with no saved state and replays the backlog in seconds. Records come back in the same order, because `network-events` has one partition. Only the timers fire at different points. Example:
  - **Live run.** Down at 10:00, opened at 10:05, unknown at 10:06, down at 10:09. One incident, starting at 10:00.
  - **Replay.** The 10:00 hold is still pending when the unknown arrives, so the unknown drops it. The incident starts at 10:09 and gets a second ID.
- **Out-of-order readings.** ADR-0001 lets `host_3` runs overlap, so readings for one serial can arrive slightly out of order. A down reading that arrives after a newer healthy one starts a hold for an outage that is already over.
- **`NOT_MONITORED` mid-outage.** ADR-0002 drops a pending device hold on a `NOT_MONITORED` reading. If that reading is a one-off vendor glitch, the next down reading starts a new hold with a later `startedAt`, and so a different ID. The simulator never produces this.
- **Given setup.** Flink 1.20, parallelism 1, `network-events` has 1 partition, and the job starts from `OffsetsInitializer.earliest()`.

## Decision

Each subsection answers one design question.

### Event time or processing time

Hold timers use **event time**. With event time, the job's clock is the readings' `observedAt`. A **watermark** is Flink's running statement that it has seen every reading up to time T. A timer fires when the watermark passes it.

- **Timestamps.** The source's watermark strategy reads `observedAt` from each record's JSON body and uses it as the record's timestamp.
- **Watermark.** The watermark is the newest `observedAt` seen minus 4 minutes. That covers overlapping `host_3` runs and hosts polled independently every 3 minutes.
- **Moved after every record.** The watermark generator emits a new watermark after each record, not on Flink's periodic 200 ms interval. The usual `forBoundedOutOfOrderness` moves the watermark on a wall-clock interval, so during a fast replay many more records pass between watermark moves than in a live run, and timers fire at different points in the data. With one partition and parallelism 1, a watermark moved after each record lands at the same point in the data on every run.
- **Deadline.** A pending hold's timer is set for `triggeringCheck.at() + hold`.

Processing time was kept as the fallback option and rejected. Fixing reading order alone does not fix restarts, because on a restart the order is already the same. Only the timers differ.

### Opening on evidence

A pending hold opens when either of these comes first:

- The timer fires, once the watermark passes the deadline.
- A reading for the key is applied with `observedAt` at or past the deadline. The hold opens first, and then the reading is applied as usual.

The watermark runs 4 minutes behind, so the timer alone opens too late. Example: down at 10:00, so the deadline is 10:05. Down at 10:03, healthy at 10:06. At 10:06 the watermark is only 10:02, and without this rule the healthy reading would cancel the hold. An 8-minute outage would raise no incident. With it, the 10:06 reading opens the incident and then resolves it.

### Which down check starts the hold

The first down check the key applies, after the ordering rule below has dropped older readings. Within the readings the key keeps, that is also the earliest `observedAt`. A reading that arrives later with an earlier `observedAt` is dropped, so it never moves `startedAt` and never changes an ID that has already been published.

### A reading older than the newest one applied

Each key stores `lastObservedAt`, the `observedAt` of the last reading it applied. A reading whose `observedAt` is not newer than that is dropped and counted in a metric. That includes an equal `observedAt`, which is the same snapshot arriving twice from overlapping `host_3` runs. A dropped reading starts, clears and opens nothing.

A reading behind the watermark is still applied if it is newer than its key's `lastObservedAt`. The function is a `KeyedProcessFunction`, not a window, so nothing is lost just for arriving after the watermark.

### `openedAt`

`openedAt` is the deadline, `triggeringCheck.at() + hold`, for both ways of opening. A replay then publishes the same `OPENED` body, not just the same ID. `resolvedAt` is already the resolving reading's `observedAt`.

### `NOT_MONITORED` and pending holds

A device's `NOT_MONITORED` reading carries no information about the device's health. A pending device hold and its timer carry on, and an open incident stays open. The reading still updates `lastObservedAt`, and it can still open a pending hold on evidence.

A device taken out of service while down therefore opens an incident once its hold runs out. That is acceptable: it was down for the full hold.

Links are unchanged. While the device is not up, every link's check is unknown, and a pending link hold is dropped, because the device's own hold covers the outage. A device's check has its own health value, `NOT_MONITORED`, so it can be told apart from a link's `UNKNOWN`.

### Quiet partitions and a stopped feed

- **`withIdleness`.** Not used. `network-events` has one partition, so no other partition can hold the watermark back. Idleness is also measured on the wall clock, which would reintroduce timing that varies from run to run.
- **Stopped feed.** The watermark only moves when data arrives. If every poller stops, pending holds wait until data returns. There is no processing-time backstop. A stopped feed already shows up as failed or missing Dagster poll runs.

## State machine

The same machine runs for the device (5-min hold) and for each link (10-min hold). Before anything below, a reading not newer than the key's `lastObservedAt` is dropped.

| From | Check | To | Emits |
| --- | --- | --- | --- |
| Healthy | Down | Pending (deadline = `at + hold`) | Nothing |
| Healthy | Up or unknown | Healthy | Nothing |
| Pending | Any, `at` at or past the deadline | Open, then the check is applied to Open | `OPENED`, then whatever Open emits |
| Pending | Down, before the deadline | Pending (deadline unchanged) | Nothing |
| Pending | Up, before the deadline | Healthy | Nothing |
| Pending | Link unknown, before the deadline | Healthy | Nothing |
| Pending | Device `NOT_MONITORED`, before the deadline | Pending (deadline unchanged) | Nothing |
| Pending | Timer fires | Open | `OPENED` |
| Open | Down, unknown or `NOT_MONITORED` | Open | Nothing |
| Open | Up | Healthy | `RESOLVED` |

## Consequences

- **Same ID on every run.** The topic's order is fixed and the job's decisions depend only on the data, so a replay publishes the same incidents, with the same IDs and bodies, as the live run. ADR-0002's note that consumers deduplicate on `incidentId` after a redeploy now holds.
- **Latency.** An incident opens at the key's first reading at or past the deadline, normally 0 to 3 minutes after it. If the key's own readings stop, the timer opens it once the watermark passes the deadline, about 4 to 7 minutes after it.
- **Stalls.** If all polling stops, nothing opens until data returns.
- **Out-of-order readings for one serial.** A reading older than one already applied for its key is dropped. If that reading was the first down reading of an outage, the incident starts later or, if the outage ends before the later deadline, isn't published. This needs one `host_3` run to publish more than 3 minutes after its snapshot, later than the next run, which the 30 s flush timeout makes unlikely. Every edge in a snapshot shares one `observedAt`, set when the vendor responds, so order within a run doesn't matter. Sorting readings by `observedAt` before deciding would close it, at the cost of holding about 4 minutes of readings in state and delaying every decision by the allowance.
- **Tests.** Harness tests move time with `processWatermark` instead of `setProcessingTime`, so runs repeat exactly.
- **Domain.** `IncidentRule` stays clock-agnostic in `exercise.incidents.domain`. It gains `lastObservedAt`, the deadline check and the `NOT_MONITORED` case.

## Alternatives considered

| Alternative | Why rejected |
| --- | --- |
| Keep processing-time timers and add only the ordering rule | Doesn't fix restarts. Replay order is already the same as live; only the timer firing points differ. |
| `forBoundedOutOfOrderness` with periodic watermarks | The watermark moves on a wall-clock interval, so a fast replay fires timers at different points in the data than the live run. |
| Triggering check is the earliest `observedAt` ever seen, replaced when an earlier down reading arrives | An ID already published as `OPENED` could change later. Dropping older readings is simpler and gives the same answer for every reading the key keeps. |
| Count readings older than the last one applied | A stale down reading after a newer healthy one would start a hold for an outage that is already over. |
| `openedAt` from the processing time of the timer | A replay would publish a different `OPENED` body for the same ID. |
| `NOT_MONITORED` drops a pending device hold (ADR-0002) | A one-off vendor glitch splits one outage into two incident IDs. |
| `withIdleness` | Does nothing with one partition, and it runs on the wall clock. |

## Implementation

Built with this decision, in PALM-40:

- `ReadingTimeWatermarks` sets each check's timestamp from `observedAt` and moves the watermark after every check.
- `IncidentHoldFunction` registers event-time timers at the deadline and counts dropped checks in the `staleChecksDropped` metric.
- `IncidentRule` keeps a `KeyState` per key: the hold and `lastObservedAt`.
- `Check.Health.NOT_MONITORED` marks a device the vendor doesn't monitor.
