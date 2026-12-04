"""Client for the vendor and company API.

`VendorApiResource` is what Dagster assets use; `VendorApiClient` is the same
client without Dagster, for use in a plain test or script. Both answer with the
decoded JSON described in `schemas`.
"""

from .client import (
    HTTP_TIMEOUT_SECONDS,
    Transport,
    VendorApiClient,
    VendorApiResponse,
)
from .errors import (
    VendorApiCallFailed,
    VendorApiError,
    VendorApiResponseError,
    VendorApiStatusError,
    VendorApiTimeout,
    VendorApiUnreachable,
)
from .resource import VendorApiResource
from .schemas import (
    CompanyDevice,
    CompanyInventoryResponse,
    CompanyLink,
    Edge,
    EdgeState,
    Link,
    LinkState,
    VendorDevicesResponse,
    VendorHost,
)
from .timestamps import VENDOR_TIME_FORMAT, parse_vendor_time

__all__ = [
    "CompanyDevice",
    "CompanyInventoryResponse",
    "CompanyLink",
    "Edge",
    "EdgeState",
    "HTTP_TIMEOUT_SECONDS",
    "Link",
    "LinkState",
    "Transport",
    "VENDOR_TIME_FORMAT",
    "VendorApiCallFailed",
    "VendorApiClient",
    "VendorApiError",
    "VendorApiResource",
    "VendorApiResponse",
    "VendorApiResponseError",
    "VendorApiStatusError",
    "VendorApiTimeout",
    "VendorApiUnreachable",
    "VendorDevicesResponse",
    "VendorHost",
    "parse_vendor_time",
]
