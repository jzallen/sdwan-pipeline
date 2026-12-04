"""The vendor API as a Dagster resource.

Builds the client from configuration, so an asset asks for devices without
knowing a base URL, a timeout or `requests`. The client keeps no connection
state, so building one per call is safe; each call opens a new connection.
A test or a job swaps in a fake by registering another object with the same
three methods under `vendor_api`.
"""

from __future__ import annotations

import dagster as dg

from sdwan_orchestration.settings import SETTINGS

from .client import HTTP_TIMEOUT_SECONDS, VendorApiClient
from .schemas import CompanyInventoryResponse, VendorDevicesResponse, VendorHost


class VendorApiResource(dg.ConfigurableResource):
    """Configurable handle on the vendor API.

    `base_url` defaults to SETTINGS.vendor_api_base (VENDOR_API_BASE), and
    `timeout_seconds` to the 240 s of ADR-0001.
    """

    base_url: str = SETTINGS.vendor_api_base
    timeout_seconds: float = HTTP_TIMEOUT_SECONDS

    def list_hosts(self) -> list[VendorHost]:
        return self._client().list_hosts()

    def fetch_host_devices(self, host: VendorHost) -> VendorDevicesResponse:
        return self._client().fetch_host_devices(host)

    def fetch_company_inventory(self) -> CompanyInventoryResponse:
        return self._client().fetch_company_inventory()

    def _client(self) -> VendorApiClient:
        return VendorApiClient(
            base_url=self.base_url,
            timeout_seconds=self.timeout_seconds,
        )
