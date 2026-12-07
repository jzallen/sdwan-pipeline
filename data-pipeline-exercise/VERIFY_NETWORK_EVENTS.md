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
- **Asset checks → `polled_within_three_minutes`**: passes for `host_1` and
  `host_2`; warns for `host_3` (just over 180 s).

The same from the command line:

```bash
# Sensor ticks: time, status, runs started, log lines
curl -s localhost:3000/graphql -H 'content-type: application/json' -d '{"query":"{ sensorOrError(sensorSelector:{repositoryLocationName:\"sdwan_orchestration.definitions\", repositoryName:\"__repository__\", sensorName:\"network_events_poll_every_3_minutes\"}){ ... on Sensor { sensorState { status ticks(limit:4){ timestamp status skipReason runIds logEvents { events { message } } } } } } }"}' \
  | jq -c '.data.sensorOrError.sensorState.status, (.data.sensorOrError.sensorState.ticks[] | {t:(.timestamp|floor|todate), status, skipReason, runs:(.runIds|length), logs:[.logEvents.events[].message]})'

# Poll-duration check results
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

To summarize the topic per run and list the edge cases of each host's latest
run, pipe the consumer into `scripts/summarize_network_events.py` (Python 3
standard library only):

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic network-events \
  --from-beginning --timeout-ms 10000 2>/dev/null \
  | python3 scripts/summarize_network_events.py
```

Expected, after a few ticks: runs of 100 / 200 / 1,000 records for
`host_1` / `host_2` / `host_3`, and for each host `n`:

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
