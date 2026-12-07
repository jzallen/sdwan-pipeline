"""Summarize network-events records read from stdin, one JSON record per line.

Pipe the console consumer into it:

    docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
        --bootstrap-server localhost:9092 --topic network-events \
        --from-beginning --timeout-ms 10000 2>/dev/null \
      | python3 scripts/summarize_network_events.py

It prints one line per poll run (host, run id, record count, observedAt) for the
most recent runs, then, for the latest run of each host, the edge cases the
end-to-end check looks for: devices without an inventory row, never-activated
devices, offline devices and their link statuses, and failed links. Lines that
are not JSON, or lack a field the summary reads, are counted and skipped.

Standard library only, so it runs with any Python 3.9+ on the host.
"""

import json
import sys
from collections import Counter, OrderedDict

RECENT_RUNS = 9
"""Three ticks of three hosts."""

REQUIRED_FIELDS = {
    "serialNumber", "host", "runId", "edgeState", "deviceStatus", "links",
    "inventoryMatched",
}
"""A line missing any of these is not a network-events record this script
knows, so it is counted as skipped rather than crashing the summary."""


def main() -> int:
    runs: "OrderedDict[str, list[dict]]" = OrderedDict()
    skipped = 0
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            record = json.loads(line)
        except json.JSONDecodeError:
            skipped += 1
            continue
        if not isinstance(record, dict) or not REQUIRED_FIELDS <= record.keys():
            skipped += 1
            continue
        runs.setdefault(record["runId"], []).append(record)

    if not runs:
        print(f"No network-events records read from stdin ({skipped} lines skipped).")
        return 1

    print(f"{sum(map(len, runs.values()))} records in {len(runs)} runs", end="")
    print(f" ({skipped} unparsable or incomplete lines skipped)" if skipped else "")
    print(f"\nLast {RECENT_RUNS} runs, oldest first:")
    print(f"  {'host':<8} {'records':>7}  {'observedAt':<21} runId")
    for run_id, records in list(runs.items())[-RECENT_RUNS:]:
        hosts = sorted({r["host"] for r in records})
        observed = sorted({r.get("observedAt", "?") for r in records})
        print(
            f"  {','.join(hosts):<8} {len(records):>7}  {','.join(observed):<21} {run_id}"
        )

    latest: dict[str, list[dict]] = {}
    for records in runs.values():
        for host in {r["host"] for r in records}:
            latest[host] = [r for r in records if r["host"] == host]

    for host in sorted(latest):
        records = latest[host]
        print(f"\n{host}: latest run {records[0].get('runId')}, {len(records)} records")
        statuses = Counter(r["deviceStatus"] for r in records)
        print(f"  deviceStatus: {dict(sorted(statuses.items()))}")
        for r in records:
            serial = r["serialNumber"]
            links = ", ".join(
                f"{link['interface']}={link['linkStatus']}" for link in r["links"]
            ) or "no links"
            failed = [l for l in r["links"] if l["linkStatus"] == "FAILED"]
            if not r["inventoryMatched"]:
                print(f"  unmatched       {serial}  inventoryMatched=false company={r.get('company')}")
            if r["deviceStatus"] == "NOT_MONITORED":
                print(f"  never-activated {serial}  {r['edgeState']} -> NOT_MONITORED, {links}")
            elif r["deviceStatus"] == "OUTAGE":
                print(f"  offline         {serial}  {r['edgeState']} -> OUTAGE, {links}")
            elif failed:
                print(f"  link failed     {serial}  {links}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
