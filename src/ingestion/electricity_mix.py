import logging
from datetime import datetime, timezone

from src.common.config import Config
from src.ingestion.bronze import write_bronze
from src.ingestion.client import ElectricityMapsClient

logger = logging.getLogger(__name__)


def ingest_electricity_mix(client: ElectricityMapsClient, config: Config) -> None:
    """Fetch the latest FR power breakdown and store it immutably in Bronze."""
    try:
        payload, source_url = client.get_electricity_mix_history(config.zone)
    except Exception:
        logger.exception("Failed to fetch electricity mix; skipping Bronze write")
        return

    write_bronze(
        payload=payload,
        stream_name="electricity_mix",
        source_url=source_url,
        data_root=config.data_root,
        ingestion_ts=datetime.now(timezone.utc),
    )
