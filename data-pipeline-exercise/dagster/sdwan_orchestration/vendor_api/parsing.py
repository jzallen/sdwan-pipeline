"""Maps the vendor API's JSON onto the models.

This module is the only owner of three wire facts: the ASP.NET camelCase field
names, the timestamp format `yyyy-MM-ddTHH:mm:ssZ`, and which values the state
enums accept. The first field that is missing or unreadable raises a
`VendorApiResponseError` naming the route and the field, located from the
response root, such as `response.edges[3].edgeState` or `response[0].host`.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Callable

from .errors import VendorApiResponseError
from .models import (
    CompanyDevice,
    CompanyInventory,
    CompanyLink,
    Edge,
    EdgeLink,
    EdgeSnapshot,
    EdgeState,
    LinkState,
    VendorHost,
)

TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
TIMESTAMP_EXAMPLE = "2026-09-01T00:00:00Z"

_ROOT = "response"


def parse_hosts(payload: Any, url: str) -> tuple[VendorHost, ...]:
    """Reads the `GET /vendor/hosts` array."""
    if not isinstance(payload, list):
        raise _refusal(f"{_ROOT}: expected a JSON array, got {_shown(payload)}", url)
    return tuple(
        _host(row, f"{_ROOT}[{index}]", url) for index, row in enumerate(payload)
    )


def parse_edge_snapshot(payload: Any, url: str) -> EdgeSnapshot:
    """Reads the `GET /vendor/{host}/devices` body."""
    body = _body(payload, url)
    return EdgeSnapshot(
        host=_text(body, "host", _ROOT, url),
        observed_at=_timestamp(body, "observedAt", _ROOT, url),
        edges=_rows(body, "edges", _ROOT, url, _edge),
    )


def parse_company_inventory(payload: Any, url: str) -> CompanyInventory:
    """Reads the `GET /company/inventory` body."""
    body = _body(payload, url)
    return CompanyInventory(
        observed_at=_timestamp(body, "observedAt", _ROOT, url),
        devices=_rows(body, "devices", _ROOT, url, _company_device),
    )


def _host(row: Any, path: str, url: str) -> VendorHost:
    return VendorHost(
        host=_text(row, "host", path, url),
        devices_path=_text(row, "devicesPath", path, url),
        device_count=_whole_number(row, "deviceCount", path, url),
        delay_minutes=_whole_number(row, "delayMinutes", path, url),
    )


def _edge(row: Any, path: str, url: str) -> Edge:
    return Edge(
        serial_number=_text(row, "serialNumber", path, url),
        edge_state=_state(row, "edgeState", path, url, EdgeState),
        edge_state_time=_timestamp(row, "edgeStateTime", path, url),
        links=_rows(row, "links", path, url, _edge_link),
    )


def _edge_link(row: Any, path: str, url: str) -> EdgeLink:
    return EdgeLink(
        interface=_text(row, "interface", path, url),
        state=_state(row, "state", path, url, LinkState),
        last_active=_timestamp(row, "lastActive", path, url),
    )


def _company_device(row: Any, path: str, url: str) -> CompanyDevice:
    return CompanyDevice(
        serial_number=_text(row, "serialNumber", path, url),
        edge_id=_whole_number(row, "edgeId", path, url),
        company_id=_text(row, "companyId", path, url),
        company_name=_text(row, "companyName", path, url),
        site_id=_text(row, "siteId", path, url),
        site_name=_text(row, "siteName", path, url),
        city=_text(row, "city", path, url),
        region=_text(row, "region", path, url),
        utc_offset_hours=_whole_number(row, "utcOffsetHours", path, url),
        management_status=_text(row, "managementStatus", path, url),
        service_tier=_text(row, "serviceTier", path, url),
        links=_rows(row, "links", path, url, _company_link),
    )


def _company_link(row: Any, path: str, url: str) -> CompanyLink:
    return CompanyLink(
        interface=_text(row, "interface", path, url),
        circuit_id=_text(row, "circuitId", path, url),
        carrier=_text(row, "carrier", path, url),
        display_name=_text(row, "displayName", path, url),
    )


def _rows(
    row: Any,
    key: str,
    path: str,
    url: str,
    parse_row: Callable[[Any, str, str], Any],
) -> tuple[Any, ...]:
    value = _present(row, key, path, url)
    if not isinstance(value, list):
        raise _refusal(f"{path}.{key}: expected a JSON array, got {_shown(value)}", url)
    return tuple(
        parse_row(item, f"{path}.{key}[{index}]", url)
        for index, item in enumerate(value)
    )


def _text(row: Any, key: str, path: str, url: str) -> str:
    value = _present(row, key, path, url)
    if isinstance(value, str):
        return value
    raise _refusal(f"{path}.{key}: expected a string, got {_shown(value)}", url)


def _whole_number(row: Any, key: str, path: str, url: str) -> int:
    value = _present(row, key, path, url)
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    raise _refusal(f"{path}.{key}: expected a whole number, got {_shown(value)}", url)


def _timestamp(row: Any, key: str, path: str, url: str) -> datetime:
    text = _text(row, key, path, url)
    try:
        moment = datetime.strptime(text, TIMESTAMP_FORMAT)
    except ValueError:
        raise _refusal(
            f"{path}.{key}: expected a UTC timestamp like {TIMESTAMP_EXAMPLE}, "
            f"got {_shown(text)}",
            url,
        ) from None
    return moment.replace(tzinfo=timezone.utc)


def _state(row: Any, key: str, path: str, url: str, states: type) -> Any:
    text = _text(row, key, path, url)
    try:
        return states(text)
    except ValueError:
        accepted = ", ".join(state.value for state in states)
        raise _refusal(
            f"{path}.{key}: expected one of {accepted}, got {_shown(text)}", url
        ) from None


def _body(payload: Any, url: str) -> dict[str, Any]:
    if isinstance(payload, dict):
        return payload
    raise _refusal(f"{_ROOT}: expected a JSON object, got {_shown(payload)}", url)


def _present(row: Any, key: str, path: str, url: str) -> Any:
    if not isinstance(row, dict):
        raise _refusal(f"{path}: expected a JSON object, got {_shown(row)}", url)
    if key not in row:
        raise _refusal(f"{path}.{key}: field is missing", url)
    return row[key]


def _refusal(problem: str, url: str) -> VendorApiResponseError:
    return VendorApiResponseError(
        f"GET {url} answered with a body this client cannot read: {problem}. "
        "The contract in vendor-api/src/VendorApi/Contracts.cs declares camelCase fields "
        f"and timestamps like {TIMESTAMP_EXAMPLE}, so the answer did not follow it. "
        f"Fix: read the payload with `curl -s {url} | head -c 400`; when the contract has "
        "changed, update sdwan_orchestration/vendor_api/parsing.py to match it."
    )


def _shown(value: Any) -> str:
    text = repr(value)
    return text if len(text) <= 60 else f"{text[:57]}..."
