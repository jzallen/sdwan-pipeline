"""The `network-events` records this pipeline publishes, and the rules behind them.

Import from the submodule you need: `network_events.schemas` for the published
shapes, `network_events.models` for the device and the link the status rules
reason about, and `network_events.enrichment` for `NetworkEventGenerator`,
which draws one record per edge of a vendor snapshot. Those three are plain
Python, so a script or a unit test imports them without Dagster, `requests` or
`confluent_kafka`.

`network_events.publisher` puts finished records on the topic. It is plain
Python too, and needs `confluent_kafka` because that is the broker's client,
but no Dagster: a script or a unit test publishes a batch without a code
location. `network_events.resources` is the only module here that imports
Dagster, wrapping that publisher as `NetworkEventsPublisherResource` for an
asset, and `network_events.definitions` registers the default resource for the
code location. This package re-exports nothing.
"""
