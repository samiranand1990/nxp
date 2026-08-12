import logging
from datetime import datetime, timezone

from src.common.config import Config
from src.ingestion.bronze import write_bronze
from src.ingestion.client import ElectricityMapsClient

logger = logging.getLogger(__name__)

# France's interconnected neighbor zones.
FR_NEIGHBOR_ZONES = ["BE", "DE", "ES", "GB", "IT-NO", "CH"]


def ingest_electricity_flows(client: ElectricityMapsClient, config: Config) -> None:
    """Fetch the latest cross-border exchange with each FR neighbor and store it in Bronze."""
    for neighbor in FR_NEIGHBOR_ZONES:
        try:
            payload, source_url = client.get_power_exchange_latest(config.zone, neighbor)
        except Exception:
            logger.exception("Failed to fetch electricity flow FR<->%s; skipping", neighbor)
            continue

        write_bronze(
            payload=payload,
            stream_name="electricity_flows",
            source_url=source_url,
            data_root=config.data_root,
            ingestion_ts=datetime.now(timezone.utc),
        )
