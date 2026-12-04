"""HTTP access to the vendor API.

The adapter that keeps URLs, timeouts, status codes and JSON out of the Dagster
assets: every call answers with models from `models` or raises a
`VendorApiError`. No `requests` exception leaves this module.
"""

from __future__ import annotations

from typing import Any, Callable, Optional
from urllib.parse import quote

import requests

from .errors import (
    VendorApiError,
    VendorApiResponseError,
    VendorApiStatusError,
    VendorApiTimeout,
    VendorApiUnreachable,
)
from .models import CompanyInventory, EdgeSnapshot, VendorHost
from .parsing import parse_company_inventory, parse_edge_snapshot, parse_hosts

HTTP_TIMEOUT_SECONDS = 240.0
"""Above the 3 minutes host_3 waits before answering (ADR-0001)."""

HOSTS_PATH = "/vendor/hosts"
COMPANY_INVENTORY_PATH = "/company/inventory"

_NOT_FOUND = 404
_FIRST_ERROR_STATUS = 400
_FIRST_SERVER_ERROR_STATUS = 500


class VendorApiClient:
    """Reads vendor hosts, one host's devices, and the company inventory.

    It retries nothing: ADR-0001 keeps retry with backoff as a follow-up.
    `transport` defaults to `requests.get`, which opens and closes a connection
    per call and so needs no session lifecycle; pass another callable with the
    same `(url, timeout=...)` shape to drive the client against a test double.
    """

    def __init__(
        self,
        base_url: str,
        timeout_seconds: float = HTTP_TIMEOUT_SECONDS,
        transport: Optional[Callable[..., Any]] = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._timeout_seconds = timeout_seconds
        self._transport = transport if transport is not None else requests.get

    def list_hosts(self) -> tuple[VendorHost, ...]:
        """Every host the vendor serves, with its devices path and wait time."""
        url = self._url(HOSTS_PATH)
        return parse_hosts(self._get(url, "the vendor host catalog"), url)

    def fetch_host_devices(self, host: str) -> EdgeSnapshot:
        """The device snapshot of one host. Waits out the host's vendor delay."""
        url = self._url(f"/vendor/{quote(host, safe='')}/devices")
        return parse_edge_snapshot(self._get(url, f"host '{host}'"), url)

    def fetch_company_inventory(self) -> CompanyInventory:
        """Every company inventory row, including rows with no vendor device."""
        url = self._url(COMPANY_INVENTORY_PATH)
        return parse_company_inventory(self._get(url, "the company inventory"), url)

    def _url(self, path: str) -> str:
        return f"{self._base_url}{path}"

    def _get(self, url: str, subject: str) -> Any:
        try:
            response = self._transport(url, timeout=self._timeout_seconds)
        except requests.Timeout as timeout:
            raise VendorApiTimeout(self._timed_out(url, subject)) from timeout
        except requests.ConnectionError as unreachable:
            raise VendorApiUnreachable(
                self._unreachable(url, subject, unreachable)
            ) from unreachable
        except requests.RequestException as failure:
            raise VendorApiError(self._call_failed(url, subject, failure)) from failure
        self._refuse_error_status(response, url, subject)
        return self._json_body(response, url, subject)

    def _refuse_error_status(self, response: Any, url: str, subject: str) -> None:
        status = response.status_code
        if status < _FIRST_ERROR_STATUS:
            return
        raise VendorApiStatusError(
            f"The vendor API refused GET {url} for {subject} with HTTP {status}: "
            f"{_api_message(response)}. {_cause_of(status)} "
            f"{_remedy_for(status, self._base_url, url)}",
            status_code=status,
        )

    def _json_body(self, response: Any, url: str, subject: str) -> Any:
        try:
            return response.json()
        except ValueError as malformed:
            raise VendorApiResponseError(
                f"GET {url} answered for {subject} with a body that is not JSON: "
                f"{malformed}. The route is declared to answer application/json, so a proxy, "
                f"an error page or a wrong base URL answered instead; the body starts with "
                f"{_body_start(response)}. Fix: check the route with "
                f"`curl -s -i {url} | head -c 400` and the base URL in VENDOR_API_BASE."
            ) from malformed

    def _timed_out(self, url: str, subject: str) -> str:
        return (
            f"GET {url} for {subject} timed out after {_seconds(self._timeout_seconds)} s. "
            "The vendor API waits one minute per host number before it answers, so host_3 "
            "needs about 3 minutes and a shorter timeout cuts the call off. "
            "Fix: keep timeout_seconds on the vendor_api resource at or above its default "
            f"{_seconds(HTTP_TIMEOUT_SECONDS)} s, and measure the route with "
            f"`curl -s -o /dev/null -w '%{{time_total}}s\\n' {url}`."
        )

    def _unreachable(self, url: str, subject: str, cause: Exception) -> str:
        return (
            f"Could not connect to the vendor API for {subject} at GET {url}: {cause}. "
            f"Nothing is listening at {self._base_url}, so the API is down or the base URL "
            "is wrong. Fix: start it with `docker compose up -d vendor-api`, check "
            f"`curl -s {self._base_url}/health`, and set VENDOR_API_BASE when the API runs "
            "elsewhere."
        )

    def _call_failed(self, url: str, subject: str, cause: Exception) -> str:
        return (
            f"GET {url} for {subject} failed: {cause}. The HTTP call itself did not "
            f"complete, so no snapshot was read. Fix: reproduce it with `curl -s -i {url}` "
            "and check the base URL in VENDOR_API_BASE."
        )


def _api_message(response: Any) -> str:
    try:
        body = response.json()
    except ValueError:
        return _body_start(response)
    if isinstance(body, dict) and isinstance(body.get("error"), str):
        return body["error"]
    return _body_start(response)


def _cause_of(status: int) -> str:
    if status == _NOT_FOUND:
        return "The route or the host is unknown to the vendor API."
    if status >= _FIRST_SERVER_ERROR_STATUS:
        return "The vendor API reported a failure of its own while answering."
    return "The vendor API rejected the request as this client sent it."


def _remedy_for(status: int, base_url: str, url: str) -> str:
    if status == _NOT_FOUND:
        return (
            f"Fix: list the hosts the API serves with `curl -s {base_url}/vendor/hosts` "
            "and poll one of those."
        )
    if status >= _FIRST_SERVER_ERROR_STATUS:
        return (
            f"Fix: check the API with `curl -s {base_url}/health` and "
            "`docker compose logs vendor-api`, then run the job again."
        )
    return (
        f"Fix: compare the request with the contract using `curl -s -i {url}`, and "
        "correct the route or host this client asks for."
    )


def _body_start(response: Any) -> str:
    text = response.text or ""
    if not text:
        return "an empty body"
    start = text[:120]
    return repr(start) if len(text) <= 120 else f"{start!r}..."


def _seconds(value: float) -> str:
    return f"{value:g}"
