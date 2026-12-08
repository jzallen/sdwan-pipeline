# Checking incidents on `network-incidents`

The commands used to see the incident job turn readings on `network-events`
into incidents on `network-incidents`, end to end. Run them from
[`data-pipeline-exercise/`](../../data-pipeline-exercise/), with readings
already flowing as in [network-events.md](network-events.md). A longer backlog
on `network-events` tests more of the job: 30 minutes or more covers every
simulator case below.

## 1. Deploy the job

```bash
docker compose up -d --build flink-job
docker compose logs flink-job          # ends with "Submitted network-incidents"
```

`docker compose up` of the whole stack submits the job too. `submit.sh`
cancels any running job first, without a savepoint, so the new job reads
`network-events` again from the earliest offset.

## 2. Confirm it is running

In the Flink UI (http://localhost:8081): **Jobs → Running Jobs** lists exactly
one job, `network-incidents`, in state RUNNING. Its graph has two boxes: the
`network-events` source chained with `checks` and `reading-time`, and
`incident-holds` chained with the `network-incidents` sink.

`staleChecksDropped` counts readings dropped because their key had already
applied a reading at the same time or later. Click the `incident-holds`
vertex, open **Metrics**, and add `0.incident-holds.staleChecksDropped`
(`0` is the subtask). From the REST API, ask the subtask's metrics, as below:
the vertex-level `/metrics` endpoint doesn't list it. Expect 0, or
close to it; only an overlapping `host_3` run that publishes late adds to it.

The same from the command line:

```bash
# Running jobs: expect one, network-incidents, RUNNING
curl -s localhost:8081/jobs/overview | jq -c '.jobs[] | {jid,name,state}'

# staleChecksDropped and the input watermark of the incident-holds operator
J=$(curl -s localhost:8081/jobs/overview | jq -r '.jobs[] | select(.state=="RUNNING") | .jid')
V=$(curl -s localhost:8081/jobs/$J | jq -r '.vertices[] | select(.name|startswith("incident-holds")) | .id')
curl -s "localhost:8081/jobs/$J/vertices/$V/subtasks/0/metrics?get=incident-holds.staleChecksDropped,incident-holds.currentInputWatermark"
```

The watermark is the newest `observedAt` read, minus 4 minutes, less 1 ms.

## 3. Read `network-incidents`

In Kafka UI (http://localhost:8082): **Topics → network-incidents →
Messages**. Records are keyed by serial number.

Or with the console consumer, with each record's publish time:

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic network-incidents --from-beginning \
  --timeout-ms 10000 --property print.key=true --property print.timestamp=true \
  --property key.separator=' | ' 2>/dev/null > incidents.log

docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic network-incidents   # record count
```

Each line is the publish time, the key and the body:

```text
CreateTime:1796708980125 | SIM-1-00001 | {"incidentId":"SIM-1-00001:DEVICE_OUTAGE:1796708620","event":"OPENED","type":"DEVICE_OUTAGE","serialNumber":"SIM-1-00001","interface":null,"startedAt":"2026-12-08T05:43:40Z","openedAt":"2026-12-08T05:48:40Z","company":{"companyId":"C-NORTH",...,"managementStatus":"Managed",...}}
CreateTime:1796709340093 | SIM-1-00016 | {"incidentId":"SIM-1-00016|GE1:LINK_FAILURE:1796708620","event":"OPENED","type":"LINK_FAILURE","serialNumber":"SIM-1-00016","interface":"GE1",...,"startedAt":"2026-12-08T05:43:40Z","openedAt":"2026-12-08T05:53:40Z",...}
CreateTime:1796709646410 | SIM-3-00007 | {"incidentId":"SIM-3-00007:DEVICE_OUTAGE:1796709285","event":"RESOLVED",...,"startedAt":"2026-12-08T05:54:45Z","resolvedAt":"2026-12-08T06:00:46Z","durationSeconds":361,...}
```

## 4. Expected incidents

Judge the whole topic, not only what was published after the deploy. The job
replays `network-events` from the start, so past outages open and resolve
again, with their original times.

For each host `n`:

| Serial | Simulator case | On `network-incidents` |
| --- | --- | --- |
| `SIM-n-00001`–`00003` | Device down for good | One `DEVICE_OUTAGE` `OPENED` per serial, no `RESOLVED`. `startedAt` is the serial's first reading on the topic. No link incidents |
| `SIM-n-00004`–`00006` | Device down 3 minutes | Nothing |
| `SIM-n-00007`–`00009` | Device down 8 minutes, every 16 minutes | One `DEVICE_OUTAGE` `OPENED` and `RESOLVED` pair per cycle |
| `SIM-n-00010`–`00012` | `GE1` down 6 minutes | Nothing |
| `SIM-n-00013`–`00015` | `GE1` down 14 minutes, every 24 minutes | One `LINK_FAILURE` pair on `GE1` per cycle. A cycle already under way at the topic's first reading may be too short to open |
| `SIM-n-00016`–`00018` | `GE1` down for good | One `LINK_FAILURE` `OPENED` on `GE1` per serial, no `RESOLVED`, nothing on `GE2` |
| `SIM-n-00019` | No inventory row | Nothing |
| `SIM-n-00020` | Never activated (`NOT_MONITORED`) | Nothing |
| `SIM-n-00021` and up | Healthy | Nothing |

Also check:

- **Key and company.** Every record's key is its `serialNumber`, and its
  `company` matches that serial's readings, including `managementStatus`.
- **Pairs.** Every `RESOLVED` has an `OPENED` with the same `incidentId`, and
  no `incidentId` is opened twice in one run of the job.
- **Publish time.** About 1 minute after `openedAt` for a device and 2 minutes
  for a link: the serial's next reading, 3 minutes after the last, opens it.
  An `OPENED` and `RESOLVED` published together means the first reading past
  the deadline was already healthy.

## 5. Hold length

`openedAt` minus `startedAt` is exactly 300 s for every device `OPENED` and
600 s for every link `OPENED`:

```bash
cut -d'|' -f3- incidents.log | jq -r 'select(.event=="OPENED")
  | [.type, ((.openedAt|fromdate) - (.startedAt|fromdate))] | @tsv' | sort | uniq -c
# <count> DEVICE_OUTAGE  300
# <count> LINK_FAILURE   600
```

Expect exactly these two lines. The `cut` drops the publish time and key that
the consumer prints in front of each body. The counts depend on how long
`network-events` has been filling.

## 6. Redeploy and compare

A redeploy should republish every past incident with the same `incidentId`
and the same body. Save the records from before, redeploy, wait for the job to
catch up, and compare:

```bash
cut -d'|' -f3- incidents.log | sort -u > before.txt
docker compose up -d --build flink-job
sleep 60                          # the job replays the backlog in seconds once it starts
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic network-incidents --from-beginning \
  --timeout-ms 10000 --property print.key=true --property key.separator=' | ' 2>/dev/null \
  | cut -d'|' -f2- | sort -u > after.txt
comm -23 before.txt after.txt     # empty: every earlier record was published again, unchanged
```

`after.txt` holds both runs' records, which `sort -u` folds into one. Lines only
in `after.txt` are outages that opened or resolved since `before.txt` was
taken.
