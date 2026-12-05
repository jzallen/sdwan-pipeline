"""The company inventory: the index itself and the asset that refreshes it.

Import from the submodule you need, so a plain caller stays plain:
`inventory.index` for `InventoryIndex` and `build_inventory_index`, which are
plain Python on top of `vendor_api.schemas`; `inventory.assets` for the
`company_inventory` asset, its check and its daily schedule, which need Dagster.
This package re-exports nothing, so importing `index` brings in no Dagster.
"""
