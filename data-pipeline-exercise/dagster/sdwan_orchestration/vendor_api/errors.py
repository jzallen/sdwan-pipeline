"""Failures of a vendor API call.

One family, one file: callers catch `VendorApiError` and no `requests`
exception ever leaves the client.
"""


class VendorApiError(Exception):
    """A vendor API call did not produce a usable answer."""


class VendorApiTimeout(VendorApiError):
    """The vendor API did not answer inside the configured timeout."""


class VendorApiUnreachable(VendorApiError):
    """The vendor API could not be reached at its base URL."""


class VendorApiStatusError(VendorApiError):
    """The vendor API answered with an error status."""

    def __init__(self, message: str, status_code: int) -> None:
        super().__init__(message)
        self.status_code = status_code


class VendorApiResponseError(VendorApiError):
    """The vendor API answered with a body this client cannot read."""
