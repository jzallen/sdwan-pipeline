"""The vendor and company API: its client, its Dagster resource, its shapes.

Import from the submodule you need, so a plain caller stays plain:
`vendor_api.resource` for `VendorApiResource`, which Dagster assets use;
`vendor_api.client` for `VendorApiClient`, the same client without Dagster, for
a plain test or script; `vendor_api.schemas` for the decoded JSON both answer
with, and `vendor_api.errors` for the failures a caller catches. This package
re-exports nothing, so importing `schemas` or `errors` brings in neither
Dagster nor `requests`.
"""
