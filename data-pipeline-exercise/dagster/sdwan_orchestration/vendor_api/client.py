"""HTTP access to the vendor API.

Keeps URLs, the timeout and status handling out of the Dagster assets, and
hands the decoded JSON on untouched: `response.json()` already matches the
TypedDicts in `schemas`. No `requests` exception leaves this module.
"""

from __future__ import annotations

from typing import Any, Protocol

import requests

from .errors import (
    VendorApiCallFailed,
    VendorApiResponseError,
    VendorApiStatusError,
    VendorApiTimeout,
    VendorApiUnreachable,
)
from .schemas import CompanyInventoryResponse, VendorDevicesResponse, VendorHost

HTTP_TIMEOUT_SECONDS = 240.0
"""Above the 3 minutes host_3 waits before answering (ADR-0001)."""

HOSTS_PATH = "/vendor/hosts"
COMPANY_INVENTORY_PATH = "/company/inventory"

_FIRST_ERROR_STATUS = 400
_SHOWN_BODY_CHARACTERS = 120
_JSON_TYPE_NAMES = {list: "array", dict: "object"}


class ApiResponse(Protocol):
    """The whole of an HTTP response this client reads."""

    status_code: int
    text: str

    def json(self) -> Any: ...


class Transport(Protocol):
    """How this client sends a GET. `requests.get` satisfies it."""

    def __call__(self, url: str, *, timeout: float) -> ApiResponse: ...


class VendorApiClient:
    """Reads vendor hosts, one host's devices, and the company inventory.

    It retries nothing: ADR-0001 keeps retry with backoff as a follow-up.
    `transport` defaults to `requests.get`, which holds no connection state;
    pass any other `Transport` to drive a test double.
    """

    def __init__(
        self,
        base_url: str,
        timeout_seconds: float = HTTP_TIMEOUT_SECONDS,
        transport: Transport | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._timeout_seconds = timeout_seconds
        self._transport = transport if transport is not None else requests.get

    def list_hosts(self) -> list[VendorHost]:
        """Every host the vendor serves, with its devices path and wait time."""
        url = self._url(HOSTS_PATH)
        subject = "the vendor host catalog"
        return self._get(url, subject, return_type=list)

    def fetch_host_devices(self, host: VendorHost) -> VendorDevicesResponse:
        """The device snapshot of one host, fetched from the `devicesPath` that
        `list_hosts()` gave for it. Waits out the host's vendor delay."""
        url = self._url(host["devicesPath"])
        subject = f"host '{host['host']}'"
        return self._get(url, subject, return_type=dict)

    def fetch_company_inventory(self) -> CompanyInventoryResponse:
        """Every company inventory row, including rows with no vendor device."""
        url = self._url(COMPANY_INVENTORY_PATH)
        subject = "the company inventory"
        return self._get(url, subject, return_type=dict)

    def _url(self, path: str) -> str:
        return f"{self._base_url}{path}"

    def _get(
        self, url: str, subject: str, *, return_type: type[list] | type[dict]
    ) -> Any:
        try:
            response = self._transport(url, timeout=self._timeout_seconds)
        except requests.Timeout as timeout:
            raise VendorApiTimeout(url, subject, self._timeout_seconds) from timeout
        except requests.ConnectionError as unreachable:
            raise VendorApiUnreachable(url, subject, str(unreachable)) from unreachable
        except requests.RequestException as failure:
            raise VendorApiCallFailed(url, subject, str(failure)) from failure
        _refuse_error_status(response, url, subject)
        body = _json_body(response, url, subject)
        if isinstance(body, return_type):
            return body
        raise VendorApiResponseError(
            url,
            subject,
            f"expected a JSON {_JSON_TYPE_NAMES[return_type]}, got {type(body).__name__}",
        )


def _refuse_error_status(response: ApiResponse, url: str, subject: str) -> None:
    if response.status_code < _FIRST_ERROR_STATUS:
        return
    raise VendorApiStatusError(
        url, subject, response.status_code, _api_message(response)
    )


def _json_body(response: ApiResponse, url: str, subject: str) -> Any:
    try:
        return response.json()
    except ValueError as malformed:
        problem = (
            f"the body is not JSON; it starts with {_body_start(response)}"
            if response.text
            else "the body is empty"
        )
        raise VendorApiResponseError(url, subject, problem) from malformed


def _api_message(response: ApiResponse) -> str:
    try:
        body = response.json()
    except ValueError:
        return _body_start(response)
    if isinstance(body, dict) and isinstance(body.get("error"), str):
        return body["error"]
    return _body_start(response)


def _body_start(response: ApiResponse) -> str:
    text = response.text or ""
    if not text:
        return "an empty body"
    return text[:_SHOWN_BODY_CHARACTERS]
