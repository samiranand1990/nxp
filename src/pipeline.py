import logging

from src.common.config import Config
from src.common.logging import configure_logging
from src.common.spark import get_spark
from src.gold.run import run_gold
from src.ingestion.client import ElectricityMapsClient
from src.ingestion.electricity_flows import ingest_electricity_flows
from src.ingestion.electricity_mix import ingest_electricity_mix
from src.silver.run import run_silver

logger = logging.getLogger(__name__)


def main() -> None:
    configure_logging()
    config = Config()

    logger.info("Bronze: fetching electricity mix and flows for zone %s", config.zone)
    client = ElectricityMapsClient(config)
    ingest_electricity_mix(client, config)
    ingest_electricity_flows(client, config)

    spark = get_spark()
    try:
        logger.info("Silver: transforming Bronze into typed Delta tables")
        run_silver(spark, config)

        logger.info("Gold: building daily relative electricity mix")
        run_gold(spark, config)
    finally:
        spark.stop()

    logger.info("Pipeline complete")


if __name__ == "__main__":
    main()
