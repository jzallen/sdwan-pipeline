"""Client for the vendor and company API.

`VendorApiResource` is what Dagster assets use; `VendorApiClient` is the same
client without Dagster, for use in a plain test or script.
"""

from .client import (
    COMPANY_INVENTORY_PATH,
    HOSTS_PATH,
    HTTP_TIMEOUT_SECONDS,
    VendorApiClient,
)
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
    "COMPANY_INVENTORY_PATH",
    "CompanyDevice",
    "CompanyInventory",
    "CompanyLink",
    "Edge",
    "EdgeLink",
    "EdgeSnapshot",
    "EdgeState",
    "HOSTS_PATH",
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
