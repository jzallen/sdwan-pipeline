"""Which hosts the `company_inventory` coverage check compares against.

`latest_tick_hosts` reads run tags from a throwaway instance, the way the poll
sensor tests do. The check itself (loading the stored inventory and serials,
reporting its result) is wiring, checked by hand against the stack;
`test_coverage.py` covers the comparison it calls.
"""

import dagster as dg
import pytest

from sdwan_orchestration.network_events.inventory_check import latest_tick_hosts

OLD_TICK = "2026-12-07T05:01:27+00:00"
NEW_TICK = "2026-12-07T05:04:27+00:00"


@pytest.fixture
def instance():
    with dg.instance_for_test() as instance:
        yield instance


def _add_run(
    instance: dg.DagsterInstance,
    run_id: str,
    tags: dict[str, str],
    job_name: str = "network_events_poll",
) -> None:
    instance.add_run(
        dg.DagsterRun(
            job_name=job_name,
            run_id=run_id,
            status=dg.DagsterRunStatus.SUCCESS,
            tags=tags,
        )
    )


def test_latest_tick_hosts__no_tagged_run__returns_none(
    instance: dg.DagsterInstance,
) -> None:
    _add_run(
        instance,
        "11111111-1111-4111-8111-111111111111",
        {"dagster/partition": "host_1"},
    )

    assert latest_tick_hosts(instance) is None


def test_latest_tick_hosts__several_ticks__returns_the_newest_ticks_hosts(
    instance: dg.DagsterInstance,
) -> None:
    # The old tick listed host_old, which the new tick no longer lists. The
    # run without a `host` tag is a manual poll and the inventory refresh is
    # not a poll, so neither names a host.
    for run_id, host, tick in [
        ("11111111-1111-4111-8111-111111111111", "host_1", OLD_TICK),
        ("11111111-1111-4111-8111-111111111112", "host_old", OLD_TICK),
        ("22222222-2222-4222-8222-222222222221", "host_2", NEW_TICK),
        ("22222222-2222-4222-8222-222222222222", "host_1", NEW_TICK),
    ]:
        _add_run(instance, run_id, {"host": host, "poll_tick": tick})
    _add_run(
        instance,
        "33333333-3333-4333-8333-333333333331",
        {"dagster/partition": "host_9", "poll_tick": NEW_TICK},
    )
    _add_run(
        instance,
        "44444444-4444-4444-8444-444444444441",
        {"host": "host_x", "poll_tick": NEW_TICK},
        job_name="company_inventory_refresh",
    )

    assert latest_tick_hosts(instance) == (NEW_TICK, ["host_1", "host_2"])
