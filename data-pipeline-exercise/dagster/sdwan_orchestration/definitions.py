import dagster as dg

from sdwan_orchestration.settings import SETTINGS

# Import the module, not its `defs`: Dagster refuses a module with two
# `Definitions` at module scope.
from sdwan_orchestration.vendor_api import definitions as vendor_api_definitions


@dg.asset(description="Confirms the code location loaded. The exercise replaces this asset.")
def pipeline_scaffold(context) -> dict:
    context.log.info("Pipeline scaffold asset loaded successfully.")
    return {
        "vendor_api_base": SETTINGS.vendor_api_base,
        "kafka_bootstrap": SETTINGS.kafka_bootstrap,
        "network_events_topic": SETTINGS.network_events_topic,
        "network_incidents_topic": SETTINGS.network_incidents_topic,
    }


defs = dg.Definitions.merge(
    vendor_api_definitions.defs,
    dg.Definitions(assets=[pipeline_scaffold]),
)
