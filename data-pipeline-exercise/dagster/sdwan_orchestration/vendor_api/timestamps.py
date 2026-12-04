"""The one reader of the vendor's timestamp format."""

from __future__ import annotations

from datetime import datetime, timezone

VENDOR_TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


def parse_vendor_time(value: str) -> datetime:
    """Reads `2026-09-01T00:00:00Z` as an aware UTC datetime.

    Raises ValueError, naming format and value, when the vendor sends another
    format. Call it where times are compared, not on every field.
    """
    return datetime.strptime(value, VENDOR_TIME_FORMAT).replace(tzinfo=timezone.utc)
