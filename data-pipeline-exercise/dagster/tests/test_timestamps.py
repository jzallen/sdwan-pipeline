"""The on-demand reader of the vendor's timestamp format."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from sdwan_orchestration.vendor_api import parse_vendor_time


def test_parse_vendor_time__z_suffix__returns_aware_utc() -> None:
    assert parse_vendor_time("2026-12-04T10:15:30Z") == datetime(
        2026, 12, 4, 10, 15, 30, tzinfo=timezone.utc
    )


def test_parse_vendor_time__another_format__raises_value_error() -> None:
    with pytest.raises(ValueError):
        parse_vendor_time("2026-12-04 10:15:30")
