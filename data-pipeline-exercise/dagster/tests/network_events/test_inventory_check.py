"""What the `company_inventory` coverage check reports from stored data.

Each test runs the check's own job against an instance where the inventory is
stored and the poll runs have stored serials for some hosts, or none, as on a
fresh stack. The `vendor_api` fixture (tests/conftest.py) lists `host_1` and
stores one inventory row, `SIM-1-00021`.
"""

import dagster as dg
import pytest

from sdwan_orchestration.inventory.assets import company_inventory
from sdwan_orchestration.network_events.inventory_check import (
    CHECK_JOB_NAME,
    company_inventory_coverage_job,
    every_row_has_a_vendor_device,
)
from sdwan_orchestration.network_events.jobs import (
    SERIALS_ASSET,
    VENDOR_HOSTS,
    network_events_published,
)
from sdwan_orchestration.network_events.resources import NetworkEventsPublisherResource


@pytest.fixture
def instance():
    with dg.instance_for_test() as instance:
        yield instance


def _store_serials(
    instance, serials_by_host: dict[str, list[str]], unpolled: tuple[str, ...] = ()
) -> None:
    """Store each host's serials as its partition, as a poll run does.

    The `unpolled` hosts get a partition and nothing stored, like a listed
    host whose polls have all failed. A test stores at least two partitions,
    as the three listed hosts are in production: the IO manager hands over a
    single stored partition as its bare value rather than a dict.
    """

    @dg.asset(key=SERIALS_ASSET, partitions_def=VENDOR_HOSTS)
    def stored_serials(context: dg.AssetExecutionContext) -> list[str]:
        return serials_by_host[context.partition_key]

    instance.add_dynamic_partitions(
        VENDOR_HOSTS.name, [*serials_by_host, *unpolled]
    )
    for host in serials_by_host:
        dg.materialize([stored_serials], instance=instance, partition_key=host)


def _run_check(instance, vendor_api) -> dg.AssetCheckEvaluation:
    defs = dg.Definitions(
        # The polled assets put the stored serials' asset in the graph; the
        # check's job never runs them.
        assets=[company_inventory, network_events_published],
        asset_checks=[every_row_has_a_vendor_device],
        jobs=[company_inventory_coverage_job],
        resources={
            "vendor_api": vendor_api,
            "network_events_publisher": NetworkEventsPublisherResource(),
        },
    )
    dg.materialize(
        [company_inventory], instance=instance, resources={"vendor_api": vendor_api}
    )
    result = defs.resolve_job_def(CHECK_JOB_NAME).execute_in_process(
        instance=instance
    )
    [evaluation] = result.get_asset_check_evaluations()
    return evaluation


def test_check__no_serials_stored__warns_naming_the_unpolled_hosts(
    instance, vendor_api
) -> None:
    evaluation = _run_check(instance, vendor_api)

    assert (
        evaluation.passed,
        evaluation.severity,
        evaluation.description,
        evaluation.metadata["unpolled_hosts"],
    ) == (
        False,
        dg.AssetCheckSeverity.WARN,
        "1 listed host(s) not polled yet, so the inventory was not compared: host_1.",
        dg.JsonMetadataValue(["host_1"]),
    )


def test_check__a_listed_host_has_no_serials__warns_naming_only_that_host(
    instance, vendor_api
) -> None:
    vendor_api.hosts_response = [
        {**vendor_api.hosts_response[0], "host": name} for name in ("host_1", "host_2")
    ]
    _store_serials(instance, {"host_1": ["SIM-1-00021"]}, unpolled=("host_2",))

    evaluation = _run_check(instance, vendor_api)

    assert (evaluation.passed, evaluation.metadata["unpolled_hosts"]) == (
        False,
        dg.JsonMetadataValue(["host_2"]),
    )


def test_check__serials_stored__lists_the_rows_no_listed_host_reports(
    instance, vendor_api
) -> None:
    # `host_old` is no longer listed, so the row only it reports still counts.
    _store_serials(
        instance, {"host_1": ["SIM-1-00099"], "host_old": ["SIM-1-00021"]}
    )

    evaluation = _run_check(instance, vendor_api)

    assert (
        evaluation.passed,
        evaluation.severity,
        evaluation.metadata["unreported_serials"],
    ) == (
        False,
        dg.AssetCheckSeverity.WARN,
        dg.JsonMetadataValue(["SIM-1-00021"]),
    )


def test_check__every_row_reported__passes(instance, vendor_api) -> None:
    _store_serials(instance, {"host_1": ["SIM-1-00021"], "host_old": []})

    evaluation = _run_check(instance, vendor_api)

    assert evaluation.passed is True
