"""Which modules a plain module is allowed to pull in.

`schemas` and `errors` are plain Python, so a plain test or script must be able
to import them without Dagster, `requests` or `confluent_kafka`. Asserting that
inside this suite would prove nothing: pytest has already imported Dagster for
the other tests, so the probe runs in a fresh interpreter, where `sys.modules`
shows exactly what the import itself loaded. A later issue that adds a plain
module adds it to `PLAIN_MODULES`.

`network_events.publisher` is checked on its own, because it is plain Python
that does import `confluent_kafka`: the broker's client is what it publishes
through. What it must still not pull in is Dagster, so a script or a unit test
publishes a batch without a code location, and `requests`, which belongs to the
vendor API side of the pipeline.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

PLAIN_MODULES = [
    "sdwan_orchestration.vendor_api.schemas",
    "sdwan_orchestration.vendor_api.errors",
    "sdwan_orchestration.network_events.schemas",
    "sdwan_orchestration.network_events.models",
    "sdwan_orchestration.network_events.enrichment",
]

_PACKAGE_ROOT = Path(__file__).resolve().parents[1]

_PROBE = """
import json
import sys

import {module}

print(json.dumps([
    name
    for name in {watched}
    if name in sys.modules
]))
"""


def _modules_loaded_by(module: str, watched: tuple[str, ...]) -> list[str]:
    """Which of `watched` a fresh interpreter loads when it imports `module`."""
    probe = subprocess.run(
        [sys.executable, "-c", _PROBE.format(module=module, watched=watched)],
        cwd=_PACKAGE_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )

    assert probe.returncode == 0, probe.stderr
    return json.loads(probe.stdout)


@pytest.mark.parametrize("module", PLAIN_MODULES)
def test_import__plain_module_in_fresh_interpreter__loads_no_dagster_requests_or_kafka(
    module: str,
) -> None:
    assert _modules_loaded_by(module, ("dagster", "requests", "confluent_kafka")) == []


def test_import__publisher_in_fresh_interpreter__loads_no_dagster_or_requests() -> None:
    assert (
        _modules_loaded_by(
            "sdwan_orchestration.network_events.publisher", ("dagster", "requests")
        )
        == []
    )
