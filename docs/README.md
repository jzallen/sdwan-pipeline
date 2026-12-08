# Design docs

Design notes for the SD-WAN monitoring pipeline exercise. The exercise source is in [`data-pipeline-exercise/`](../data-pipeline-exercise/), extracted unchanged from the zip at the project root, which is kept as the original.

| Path | What it is |
| --- | --- |
| [adr/0001-dagster-polling-enrichment-publishing.md](adr/0001-dagster-polling-enrichment-publishing.md) | How the producer polls slow vendor hosts, enriches edges, and what it publishes |
| [adr/0002-flink-incident-hold-timers.md](adr/0002-flink-incident-hold-timers.md) | How outages are held before incidents open, and how they resolve |
| [adr/0003-incident-identity-from-reading-time.md](adr/0003-incident-identity-from-reading-time.md) | How the job keeps the same incident ID for an outage on every run, however readings arrive |
| [features/network_incidents.feature](features/network_incidents.feature) | Incident rules as Gherkin scenarios, in business terms |
| [diagrams/01-container.md](diagrams/01-container.md) | What runs and how data moves |
| [diagrams/02-polling-sequence.md](diagrams/02-polling-sequence.md) | Two sensor ticks, showing per-host runs and the `host_3` overlap |
| [diagrams/03-incident-state-machine.md](diagrams/03-incident-state-machine.md) | Per-device and per-link incident states |
| [verification/network-events.md](verification/network-events.md) | Commands to check, from a clean start, that enriched readings reach `network-events` |
| [verification/network-incidents.md](verification/network-incidents.md) | Commands to deploy the incident job and check the incidents it writes to `network-incidents` |

Diagrams are Mermaid, which GitHub and VS Code's Markdown preview render. The feature file is a written specification of the incident rules. It is not wired to automated tests.
