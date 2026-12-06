"""The company inventory: a cached copy of `GET /company/inventory`.

`inventory.assets` holds the `company_inventory` asset and its daily schedule.
The `InventoryIndex` shape it stores is in `vendor_api.schemas`, so plain code
can import it without Dagster. This package re-exports nothing.
"""
