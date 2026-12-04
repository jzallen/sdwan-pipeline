"""Test doubles for the vendor API: a transport stand-in and canned responses.

The responses are real `requests.Response` objects, so `.json()`, `.text` and
the status handling under test run the library's own code instead of a
hand-written echo of it.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Optional

import requests


@dataclass(frozen=True)
class Call:
    """One recorded call, so a test can assert URL and timeout."""

    url: str
    timeout: Optional[float]


class FakeTransport:
    """Stands in for `requests.get`: one prepared response, or one error."""

    def __init__(
        self,
        response: Optional[requests.Response] = None,
        error: Optional[Exception] = None,
    ) -> None:
        self._response = response
        self._error = error
        self.calls: list[Call] = []

    def __call__(self, url: str, timeout: Optional[float] = None) -> requests.Response:
        self.calls.append(Call(url=url, timeout=timeout))
        if self._error is not None:
            raise self._error
        return self._response

    @property
    def requested_url(self) -> str:
        return self.calls[-1].url

    @property
    def requested_timeout(self) -> Optional[float]:
        return self.calls[-1].timeout


def json_response(payload: Any, status_code: int = 200) -> requests.Response:
    """A response carrying `payload` as JSON, as ASP.NET would send it."""
    return _response(json.dumps(payload).encode(), status_code, "application/json")


def text_response(body: str, status_code: int = 200) -> requests.Response:
    """A response carrying something other than JSON."""
    return _response(body.encode(), status_code, "text/html")


def _response(body: bytes, status_code: int, content_type: str) -> requests.Response:
    response = requests.Response()
    response.status_code = status_code
    response._content = body
    response.encoding = "utf-8"
    response.headers["Content-Type"] = content_type
    return response
