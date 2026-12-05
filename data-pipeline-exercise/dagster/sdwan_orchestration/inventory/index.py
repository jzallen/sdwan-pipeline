"""The company inventory rows, keyed by device serial number.

`GET /company/inventory` answers with a flat list of rows; a poller holds a
serial number and needs that one row. This module keys the list by serial
number once, so a later step looks a device up instead of scanning the list.
Plain Python: it reads only the shapes in `vendor_api.schemas` and needs no
Dagster and no `requests`.

The rows are kept exactly as the API returns them. The index is a cache of an
expensive, rarely changing answer, not a view of it: picking the fields a
published record needs out of a row is enrichment's job.
"""

from __future__ import annotations

from sdwan_orchestration.vendor_api.schemas import (
    CompanyDevice,
    CompanyInventoryResponse,
)

InventoryIndex = dict[str, CompanyDevice]
"""Every inventory row, unchanged, keyed by its `serialNumber`."""


def build_inventory_index(response: CompanyInventoryResponse) -> InventoryIndex:
    """Key every row of one inventory response by its serial number.

    Every row is indexed, including a `COMPANY-ONLY-*` row that no vendor host
    reports: the check on the asset reports those, it is not this function's
    job to hide them. Should the inventory repeat a serial number, the last row
    with it wins, as with any dict built from a list.
    """
    return {device["serialNumber"]: device for device in response["devices"]}
