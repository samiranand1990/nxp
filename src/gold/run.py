from pyspark.sql import SparkSession

from src.common.config import Config
from src.common.delta import write_delta
from src.common.quality import check_gold_daily_mix
from src.gold.daily_mix import build_daily_relative_mix


def run_gold(spark: SparkSession, config: Config) -> None:
    silver_path = f"{config.data_root}/silver/electricity_mix"
    silver_df = spark.read.format("delta").load(silver_path)

    gold_df = build_daily_relative_mix(silver_df)
    check_gold_daily_mix(gold_df)
    write_delta(gold_df, f"{config.data_root}/gold/daily_relative_mix", ["date"])
