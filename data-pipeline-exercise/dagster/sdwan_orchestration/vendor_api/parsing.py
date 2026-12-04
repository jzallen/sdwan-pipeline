"""Maps the vendor API's JSON onto the models.

This module is the only owner of three wire facts: the ASP.NET camelCase field
names, the timestamp format `yyyy-MM-ddTHH:mm:ssZ`, and which values the state
enums accept. A payload is read in one pass: every independent field problem is
collected and reported together, located by its JSON path.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Callable, Sequence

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

_RESPONSE = "response"
_MAX_SHOWN_DEFECTS = 10


class _Defect(Exception):
    """One located problem in a payload. Collected, never raised to a caller."""


def parse_hosts(payload: Any, url: str) -> tuple[VendorHost, ...]:
    """Reads the `GET /vendor/hosts` array."""
    defects: list[str] = []
    hosts = _each(_array(payload, url), "", _host, defects)
    _refuse(defects, url)
    return hosts


def parse_edge_snapshot(payload: Any, url: str) -> EdgeSnapshot:
    """Reads the `GET /vendor/{host}/devices` body."""
    body = _object(payload, url)
    defects: list[str] = []
    host = _read(body, "host", _text, _RESPONSE, defects)
    observed_at = _read(body, "observedAt", _timestamp, _RESPONSE, defects)
    edges = _rows(body, "edges", _edge, _RESPONSE, defects)
    _refuse(defects, url)
    return EdgeSnapshot(host=host, observed_at=observed_at, edges=edges)


def parse_company_inventory(payload: Any, url: str) -> CompanyInventory:
    """Reads the `GET /company/inventory` body."""
    body = _object(payload, url)
    defects: list[str] = []
    observed_at = _read(body, "observedAt", _timestamp, _RESPONSE, defects)
    devices = _rows(body, "devices", _company_device, _RESPONSE, defects)
    _refuse(defects, url)
    return CompanyInventory(observed_at=observed_at, devices=devices)


def _host(row: Any, path: str) -> VendorHost:
    defects: list[str] = []
    host = _read(row, "host", _text, path, defects)
    devices_path = _read(row, "devicesPath", _text, path, defects)
    device_count = _read(row, "deviceCount", _whole_number, path, defects)
    delay_minutes = _read(row, "delayMinutes", _whole_number, path, defects)
    _give_up(defects)
    return VendorHost(
        host=host,
        devices_path=devices_path,
        device_count=device_count,
        delay_minutes=delay_minutes,
    )


def _edge(row: Any, path: str) -> Edge:
    defects: list[str] = []
    serial_number = _read(row, "serialNumber", _text, path, defects)
    edge_state = _read(row, "edgeState", _edge_state, path, defects)
    edge_state_time = _read(row, "edgeStateTime", _timestamp, path, defects)
    links = _rows(row, "links", _edge_link, path, defects)
    _give_up(defects)
    return Edge(
        serial_number=serial_number,
        edge_state=edge_state,
        edge_state_time=edge_state_time,
        links=links,
    )


def _edge_link(row: Any, path: str) -> EdgeLink:
    defects: list[str] = []
    interface = _read(row, "interface", _text, path, defects)
    state = _read(row, "state", _link_state, path, defects)
    last_active = _read(row, "lastActive", _timestamp, path, defects)
    _give_up(defects)
    return EdgeLink(interface=interface, state=state, last_active=last_active)


def _company_device(row: Any, path: str) -> CompanyDevice:
    defects: list[str] = []
    serial_number = _read(row, "serialNumber", _text, path, defects)
    edge_id = _read(row, "edgeId", _whole_number, path, defects)
    company_id = _read(row, "companyId", _text, path, defects)
    company_name = _read(row, "companyName", _text, path, defects)
    site_id = _read(row, "siteId", _text, path, defects)
    site_name = _read(row, "siteName", _text, path, defects)
    city = _read(row, "city", _text, path, defects)
    region = _read(row, "region", _text, path, defects)
    utc_offset_hours = _read(row, "utcOffsetHours", _whole_number, path, defects)
    management_status = _read(row, "managementStatus", _text, path, defects)
    service_tier = _read(row, "serviceTier", _text, path, defects)
    links = _rows(row, "links", _company_link, path, defects)
    _give_up(defects)
    return CompanyDevice(
        serial_number=serial_number,
        edge_id=edge_id,
        company_id=company_id,
        company_name=company_name,
        site_id=site_id,
        site_name=site_name,
        city=city,
        region=region,
        utc_offset_hours=utc_offset_hours,
        management_status=management_status,
        service_tier=service_tier,
        links=links,
    )


def _company_link(row: Any, path: str) -> CompanyLink:
    defects: list[str] = []
    interface = _read(row, "interface", _text, path, defects)
    circuit_id = _read(row, "circuitId", _text, path, defects)
    carrier = _read(row, "carrier", _text, path, defects)
    display_name = _read(row, "displayName", _text, path, defects)
    _give_up(defects)
    return CompanyLink(
        interface=interface,
        circuit_id=circuit_id,
        carrier=carrier,
        display_name=display_name,
    )


def _read(
    row: Any,
    key: str,
    reader: Callable[[Any, str, str], Any],
    path: str,
    defects: list[str],
) -> Any:
    try:
        return reader(row, key, path)
    except _Defect as defect:
        defects.append(str(defect))
        return None


def _rows(
    row: Any,
    key: str,
    parse_row: Callable[[Any, str], Any],
    path: str,
    defects: list[str],
) -> tuple[Any, ...]:
    raw = _read(row, key, _sequence, path, defects)
    if raw is None:
        return ()
    return _each(raw, _path(path, key), parse_row, defects)


def _each(
    rows: Sequence[Any],
    name: str,
    parse_row: Callable[[Any, str], Any],
    defects: list[str],
) -> tuple[Any, ...]:
    parsed = []
    for index, row in enumerate(rows):
        try:
            parsed.append(parse_row(row, f"{name}[{index}]"))
        except _Defect as defect:
            defects.append(str(defect))
    return tuple(parsed)


def _text(row: Any, key: str, path: str) -> str:
    value = _present(row, key, path)
    if isinstance(value, str):
        return value
    raise _Defect(f"{_path(path, key)}: expected a string, got {_shown(value)}")


def _whole_number(row: Any, key: str, path: str) -> int:
    value = _present(row, key, path)
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    raise _Defect(f"{_path(path, key)}: expected a whole number, got {_shown(value)}")


def _timestamp(row: Any, key: str, path: str) -> datetime:
    text = _text(row, key, path)
    try:
        moment = datetime.strptime(text, TIMESTAMP_FORMAT)
    except ValueError:
        raise _Defect(
            f"{_path(path, key)}: expected a UTC timestamp like {TIMESTAMP_EXAMPLE}, "
            f"got {_shown(text)}"
        ) from None
    return moment.replace(tzinfo=timezone.utc)


def _edge_state(row: Any, key: str, path: str) -> EdgeState:
    return _state(row, key, path, EdgeState)


def _link_state(row: Any, key: str, path: str) -> LinkState:
    return _state(row, key, path, LinkState)


def _state(row: Any, key: str, path: str, states: type) -> Any:
    text = _text(row, key, path)
    try:
        return states(text)
    except ValueError:
        accepted = ", ".join(state.value for state in states)
        raise _Defect(
            f"{_path(path, key)}: expected one of {accepted}, got {_shown(text)}"
        ) from None


def _sequence(row: Any, key: str, path: str) -> list[Any]:
    value = _present(row, key, path)
    if isinstance(value, list):
        return value
    raise _Defect(f"{_path(path, key)}: expected a JSON array, got {_shown(value)}")


def _present(row: Any, key: str, path: str) -> Any:
    if not isinstance(row, dict):
        raise _Defect(f"{path}: expected a JSON object, got {_shown(row)}")
    if key not in row:
        raise _Defect(f"{_path(path, key)}: field is missing")
    return row[key]


def _array(payload: Any, url: str) -> list[Any]:
    if isinstance(payload, list):
        return payload
    _refuse([f"{_RESPONSE}: expected a JSON array, got {_shown(payload)}"], url)


def _object(payload: Any, url: str) -> dict[str, Any]:
    if isinstance(payload, dict):
        return payload
    _refuse([f"{_RESPONSE}: expected a JSON object, got {_shown(payload)}"], url)


def _path(path: str, key: str) -> str:
    return f"{path}.{key}" if path else key


def _give_up(defects: list[str]) -> None:
    if defects:
        raise _Defect("; ".join(defects))


def _refuse(defects: list[str], url: str) -> None:
    if not defects:
        return
    shown = defects[:_MAX_SHOWN_DEFECTS]
    hidden = len(defects) - len(shown)
    more = f" and {hidden} further problem(s)" if hidden else ""
    raise VendorApiResponseError(
        f"GET {url} answered with a body this client cannot read: "
        f"{len(defects)} field problem(s): {'; '.join(shown)}{more}. "
        "The contract in vendor-api/src/VendorApi/Contracts.cs declares camelCase fields "
        f"and timestamps like {TIMESTAMP_EXAMPLE}, so the answer did not follow it. "
        f"Fix: read the payload with `curl -s {url} | head -c 400`; when the contract has "
        "changed, update sdwan_orchestration/vendor_api/parsing.py to match it."
    )


def _shown(value: Any) -> str:
    text = repr(value)
    return text if len(text) <= 60 else f"{text[:57]}..."
