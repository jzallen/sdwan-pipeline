"""Failures of a vendor API call.

One family, one file: callers catch `VendorApiError` and no `requests`
exception leaves the client. Each class carries the facts of the failure as
fields, so it can be compared and logged as a value.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(unsafe_hash=True)
class VendorApiError(Exception):
    """A vendor API call did not produce a usable answer."""

    url: str
    subject: str

    def __str__(self) -> str:
        return f"GET {self.url} for {self.subject} did not answer usably."


@dataclass(unsafe_hash=True)
class VendorApiTimeout(VendorApiError):
    """The vendor API did not answer inside the configured timeout."""

    timeout_seconds: float

    def __str__(self) -> str:
        return (
            f"GET {self.url} for {self.subject} timed out after "
            f"{self.timeout_seconds:g} s. Raise timeout_seconds if the host needs longer."
        )


@dataclass(unsafe_hash=True)
class VendorApiUnreachable(VendorApiError):
    """The vendor API could not be reached at its base URL."""

    cause: str

    def __str__(self) -> str:
        return (
            f"Could not reach the vendor API for {self.subject} at GET {self.url}: "
            f"{self.cause}. Check VENDOR_API_BASE and that vendor-api is running."
        )


@dataclass(unsafe_hash=True)
class VendorApiStatusError(VendorApiError):
    """The vendor API answered with an error status."""

    status_code: int
    api_message: str

    def __str__(self) -> str:
        return (
            f"The vendor API refused GET {self.url} for {self.subject} with HTTP "
            f"{self.status_code}: {self.api_message}."
        )


@dataclass(unsafe_hash=True)
class VendorApiResponseError(VendorApiError):
    """The vendor API answered with a body this client cannot read."""

    problem: str

    def __str__(self) -> str:
        return (
            f"GET {self.url} for {self.subject} answered a body this client cannot "
            f"read: {self.problem}."
        )


@dataclass(unsafe_hash=True)
class VendorApiCallFailed(VendorApiError):
    """The HTTP call failed for another transport reason."""

    cause: str

    def __str__(self) -> str:
        return f"GET {self.url} for {self.subject} failed: {self.cause}."
