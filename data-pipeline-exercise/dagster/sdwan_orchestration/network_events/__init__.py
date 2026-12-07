"""The `network-events` records this pipeline publishes, and the rules behind them.

Import from the submodule you need: `network_events.schemas` for the published
shapes, `network_events.models` for the device and the link the status rules
reason about, and `network_events.enrichment` for `NetworkEventGenerator`,
which draws one record per edge of a vendor snapshot, and
`network_events.coverage` for the comparison behind the inventory coverage
check. Those four are plain Python, so a script or a unit test imports them
without Dagster, `requests` or `confluent_kafka`. `network_events.publisher`
needs `confluent_kafka` but not Dagster; only `resources`, `jobs`,
`inventory_check` and `definitions` import Dagster. This package
re-exports nothing.
"""
