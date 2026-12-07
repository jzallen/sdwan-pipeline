# Checking readings on `network-events`

The commands used to see enriched readings on `network-events`, end to end.
Run them from this directory (`data-pipeline-exercise/`).

## 1. Start from clean

```bash
docker compose down -v          # drops the Dagster instance volume and Kafka data
docker compose up --build -d
docker compose ps -a            # kafka and vendor-api report (healthy); kafka-init exited (0)
```

The vendor API must run with the real delays. Check the scale is 1:

```bash
docker compose exec vendor-api printenv VENDOR_DELAY_SCALE   # 1
```

## 2. Materialize the company inventory (manual, once)

On a fresh Dagster instance `company_inventory` is not materialized on its own:
its `on_missing()` automation condition does not fire. The poll sensor skips
every tick until the inventory exists, with the skip reason
"company_inventory has not been materialized yet". Materialize it once:

```bash
docker compose exec dagster-daemon \
  dagster asset materialize -m sdwan_orchestration.definitions --select company_inventory
```

Or, in the Dagster UI (http://localhost:3000): **Assets → company_inventory →
Materialize**. After that, the `company_inventory_daily` schedule refreshes it
at midnight UTC.

## 3. Watch the sensor and the runs

In the Dagster UI:

- **Automation → `network_events_poll_every_3_minutes`**: Running. The first
  tick after the inventory exists adds the `host_1`, `host_2` and `host_3`
  partitions of `vendor_hosts` and starts three `network_events_poll` runs.
  It starts three more about every 3 minutes. A tick's log says
  "`host_3` still has 1 earlier run(s) in flight; polling it again" when a
  `host_3` run overlaps the next tick.
- **Runs**: `host_1`, `host_2` and `host_3` runs take about 1, 2 and 3 minutes.
  Each materialization of `network_events_published` shows `records`
  100 / 200 / 1,000 and `poll_seconds`.
  Every run of one tick carries the same `poll_tick` tag, the tick's UTC time
  to the second. Click the tag on a run, or filter the Runs page by
  `poll_tick=2026-12-07T05:04:27+00:00`, to see that tick's three runs and nothing
  else. `host=host_3` still filters one host's runs across ticks.
- **Asset checks → `polled_within_three_minutes`**: the check is partitioned
  by host, like the asset, so each host keeps its own status instead of the
  newest run replacing one status for the whole asset. **Assets →
  `network_events_published` → Checks** shows the check's partition status, and
  the asset's partitions page shows it per host: `host_1` and `host_2` pass;
  `host_3` warns (just over 180 s). While a tick's runs are in flight, only
  the hosts being polled read as in progress.
  Dagster 1.13 calls a partitioned asset check a preview feature, and the code
  location logs that warning at import.

The same from the command line:

```bash
# Sensor ticks: time, status, runs started, log lines
curl -s localhost:3000/graphql -H 'content-type: application/json' -d '{"query":"{ sensorOrError(sensorSelector:{repositoryLocationName:\"sdwan_orchestration.definitions\", repositoryName:\"__repository__\", sensorName:\"network_events_poll_every_3_minutes\"}){ ... on Sensor { sensorState { status ticks(limit:4){ timestamp status skipReason runIds logEvents { events { message } } } } } } }"}' \
  | jq -c '.data.sensorOrError.sensorState.status, (.data.sensorOrError.sensorState.ticks[] | {t:(.timestamp|floor|todate), status, skipReason, runs:(.runIds|length), logs:[.logEvents.events[].message]})'

# Poll-duration check, per host: which partitions passed, failed or are still
# running, and the execution behind the latest materialization
curl -s localhost:3000/graphql -H 'content-type: application/json' -d '{"query":"{ assetNodeOrError(assetKey:{path:[\"network_events_published\"]}){ ... on AssetNode { assetChecksOrError { ... on AssetChecks { checks { name partitionStatuses { ... on AssetCheckDefaultPartitionStatuses { succeededPartitions failedPartitions inProgressPartitions skippedPartitions executionFailedPartitions } } executionForLatestMaterialization { partition status evaluation { success severity description } } } } } } } }"}' \
  | jq -c '.data.assetNodeOrError.assetChecksOrError.checks[] | {name, partitions: .partitionStatuses, latest: .executionForLatestMaterialization}'

# The check's last evaluations, each with the host it ran for
curl -s localhost:3000/graphql -H 'content-type: application/json' -d '{"query":"{ assetCheckExecutions(assetKey:{path:[\"network_events_published\"]}, checkName:\"polled_within_three_minutes\", limit:6){ partition status runId timestamp evaluation { success severity description } } }"}' \
  | jq -c '.data.assetCheckExecutions[] | {host:.partition, status, t:(.timestamp|floor|todate), desc:.evaluation.description}'

# One tick's runs, by the tag every run request of that tick carries
curl -s localhost:3000/graphql -H 'content-type: application/json' -d '{"query":"{ runsOrError(filter:{tags:[{key:\"poll_tick\", value:\"2026-12-07T05:04:27+00:00\"}]}){ ... on Runs { results { runId status tags { key value } } } } }"}' \
  | jq -c '.data.runsOrError.results[] | {runId, status, host:[.tags[] | select(.key=="host").value][0]}'

# Every check evaluation as the daemon logged it, host by host
docker compose logs dagster-daemon | grep -o "Asset check 'polled_within_three_minutes'.*"

# Vendor routes called: one /vendor/hosts per sensor tick, /vendor/<host>/devices
# per run, and no /company/inventory between inventory refreshes
docker compose logs --since 15m vendor-api | grep -oE 'GET http://vendor-api:8080/(vendor|company)[^ ]*' | sort | uniq -c
```

## 4. Read `network-events`

In Kafka UI (http://localhost:8082): **Topics → network-events → Messages**.
Records are keyed by serial number.

Or with the console consumer:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic network-events --from-beginning \
  --property print.key=true --property key.separator=' | ' --max-messages 3
```

A reading looks like this:

```text
SIM-1-00001 | {"schemaVersion": 1, "serialNumber": "SIM-1-00001", "host": "host_1", "observedAt": "...", "edgeState": "OFFLINE", "edgeStateTime": "2026-09-01T00:00:00Z", "deviceStatus": "OUTAGE", "links": [{"interface": "GE1", "state": "DISCONNECTED", "lastActive": "2026-09-01T00:00:00Z", "linkStatus": "UNKNOWN", "circuitId": "CKT-SIM-1-00001-GE1", "carrier": "Metro Fiber"}, ...], "inventoryMatched": true, "company": {"companyId": "C-NORTH", "companyName": "Northwind Clinics", "siteId": "SITE-1001", ...}, "runId": "..."}
```

Expected, after a few ticks: runs of 100 / 200 / 1,000 records for
`host_1` / `host_2` / `host_3` (the `records` metadata of each run in Dagster),
and for each host `n`:

| Edge case | Serial | On the topic |
| --- | --- | --- |
| Offline device | `SIM-n-00001`–`00003` | `deviceStatus: OUTAGE`, every link `linkStatus: UNKNOWN` |
| Outage that comes and goes | `SIM-n-00004`–`00009` | `OUTAGE` with links `UNKNOWN` in some ticks, `HEALTHY` in others |
| Link failure that comes and goes | `SIM-n-00010`–`00015` | `GE1` `FAILED` in some ticks, `HEALTHY` in others |
| Failed link | `SIM-n-00016`–`00018` | `GE1` `linkStatus: FAILED`, `GE2` `HEALTHY` |
| No inventory row | `SIM-n-00019` | `inventoryMatched: false`, `company: null` |
| Never activated | `SIM-n-00020` | `deviceStatus: NOT_MONITORED`, no links |

Devices `00021` and up are always `HEALTHY`, with their company details.
`00004`–`00015` follow minute-based windows in the vendor simulator, so the
OUTAGE and FAILED counts change from tick to tick.

To pull one example of each edge case for `host_1` off the topic, filter the
console consumer by key. Each of these serials appears once per tick, so the
last four lines are the latest tick's readings:

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic network-events --from-beginning \
  --timeout-ms 10000 --property print.key=true 2>/dev/null \
  | grep -E '^SIM-1-000(01|16|19|20)\s' | tail -4
```

`SIM-1-00001` is offline, `00016` has a failed `GE1`, `00019` has no inventory
row and `00020` was never activated. Swap `SIM-1` for `SIM-2` or `SIM-3` for
the other hosts.
