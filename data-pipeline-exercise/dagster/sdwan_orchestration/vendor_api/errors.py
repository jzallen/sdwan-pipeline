"""Failures of a vendor API call.

Callers catch `VendorApiError`; no `requests` exception leaves the client.
Each message names the URL and the host or route it was for.
"""

from __future__ import annotations


class VendorApiError(Exception):
    """A vendor API call did not produce a usable answer."""

    def __init__(self, message: str, url: str) -> None:
        super().__init__(message)
        self.url = url


class VendorApiTimeout(VendorApiError):
    """The vendor API did not answer inside the configured timeout."""

    def __init__(self, url: str, subject: str, timeout_seconds: float) -> None:
        super().__init__(
            f"GET {url} for {subject} timed out after {timeout_seconds:g} s. "
            "Raise timeout_seconds if the host needs longer.",
            url,
        )
        self.timeout_seconds = timeout_seconds


class VendorApiUnreachable(VendorApiError):
    """The vendor API could not be reached at its base URL."""

    def __init__(self, url: str, subject: str, cause: str) -> None:
        super().__init__(
            f"Could not reach the vendor API for {subject} at GET {url}: {cause}. "
            "Check VENDOR_API_BASE and that vendor-api is running.",
            url,
        )


class VendorApiStatusError(VendorApiError):
    """The vendor API answered with an error status."""

    def __init__(self, url: str, subject: str, status_code: int, api_message: str) -> None:
        super().__init__(
            f"The vendor API refused GET {url} for {subject} with HTTP "
            f"{status_code}: {api_message}.",
            url,
        )
        self.status_code = status_code


class VendorApiResponseError(VendorApiError):
    """The vendor API answered with a body this client cannot read."""

    def __init__(self, url: str, subject: str, problem: str) -> None:
        super().__init__(
            f"GET {url} for {subject} answered a body this client cannot read: {problem}.",
            url,
        )


class VendorApiCallFailed(VendorApiError):
    """The HTTP call failed for another transport reason."""

    def __init__(self, url: str, subject: str, cause: str) -> None:
        super().__init__(f"GET {url} for {subject} failed: {cause}.", url)
