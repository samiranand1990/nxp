import logging

from pyspark.sql import SparkSession

from src.common.bronze_reader import read_bronze
from src.common.config import Config
from src.common.delta import upsert_delta
from src.common.quality import check_silver_electricity_mix
from src.common.state import load_state, save_state
from src.silver.flows import transform_electricity_flows
from src.silver.mix import transform_electricity_mix

logger = logging.getLogger(__name__)


def _with_date_partitions(df):
    return df.selectExpr(
        "*",
        "year(datetime) as year",
        "month(datetime) as month",
        "day(datetime) as day",
    )


def run_silver(spark: SparkSession, config: Config) -> None:
    """Incrementally process only Bronze records ingested since the last successful run."""
    state = load_state(config.data_root)

    mix_records = read_bronze(config.data_root, "electricity_mix", since=state.get("electricity_mix"))
    if mix_records:
        mix_df = transform_electricity_mix(spark, mix_records)
        check_silver_electricity_mix(mix_df)
        mix_df = _with_date_partitions(mix_df)
        upsert_delta(
            spark,
            mix_df,
            f"{config.data_root}/silver/electricity_mix",
            ["year", "month", "day"],
            merge_keys=["zone", "datetime", "energy_source"],
        )
        save_state(config.data_root, {"electricity_mix": max(r["ingestion_timestamp"] for r in mix_records)})
    else:
        logger.info("No new electricity_mix Bronze records since last run; skipping Silver write")

    flow_records = read_bronze(config.data_root, "electricity_flows", since=state.get("electricity_flows"))
    if flow_records:
        flows_df = transform_electricity_flows(spark, flow_records)
        flows_df = _with_date_partitions(flows_df)
        upsert_delta(
            spark,
            flows_df,
            f"{config.data_root}/silver/electricity_flows",
            ["year", "month", "day"],
            merge_keys=["zone1", "zone2", "direction", "datetime"],
        )
        save_state(
            config.data_root, {"electricity_flows": max(r["ingestion_timestamp"] for r in flow_records)}
        )
    else:
        logger.info("No new electricity_flows Bronze records since last run; skipping Silver write")
