"""The `network-events` records this pipeline publishes, and the rules behind them.

Import from the submodule you need: `network_events.record` for the published
shapes, `network_events.enrichment` for `enrich`, which derives them from a
vendor snapshot. Both are plain Python, so a script or a unit test imports them
without Dagster, `requests` or `confluent_kafka`. This package re-exports
nothing.
"""
