"""What the vendor API contributes to a code location.

Registers the default `VendorApiResource` under `vendor_api`, next to the
resource it configures, so the code location merges this in instead of naming
the resource itself.
"""

import dagster as dg

from .resource import VendorApiResource

defs = dg.Definitions(resources={"vendor_api": VendorApiResource()})
