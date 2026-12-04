"""Client for the vendor and company API.

`VendorApiResource` is what Dagster assets use; `VendorApiClient` is the same
client without Dagster, for use in a plain test or script.
"""

from .client import HTTP_TIMEOUT_SECONDS, VendorApiClient
from .errors import (
    VendorApiError,
    VendorApiResponseError,
    VendorApiStatusError,
    VendorApiTimeout,
    VendorApiUnreachable,
)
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
from .resource import VendorApiResource

__all__ = [
    "CompanyDevice",
    "CompanyInventory",
    "CompanyLink",
    "Edge",
    "EdgeLink",
    "EdgeSnapshot",
    "EdgeState",
    "HTTP_TIMEOUT_SECONDS",
    "LinkState",
    "VendorApiClient",
    "VendorApiError",
    "VendorApiResource",
    "VendorApiResponseError",
    "VendorApiStatusError",
    "VendorApiTimeout",
    "VendorApiUnreachable",
    "VendorHost",
]
