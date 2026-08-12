from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from src.common.config import Config
from src.common.delta import write_delta
from src.common.quality import check_gold_daily_mix
from src.gold.daily_mix import build_daily_relative_mix
from src.gold.daily_net_flows import build_daily_net_exports, build_daily_net_imports


def run_gold(spark: SparkSession, config: Config) -> None:
    mix_path = f"{config.data_root}/silver/electricity_mix"
    if DeltaTable.isDeltaTable(spark, mix_path):
        silver_mix_df = spark.read.format("delta").load(mix_path)
        gold_mix_df = build_daily_relative_mix(silver_mix_df)
        check_gold_daily_mix(gold_mix_df)
        write_delta(gold_mix_df, f"{config.data_root}/gold/daily_relative_mix", ["date"])

    flows_path = f"{config.data_root}/silver/electricity_flows"
    if DeltaTable.isDeltaTable(spark, flows_path):
        silver_flows_df = spark.read.format("delta").load(flows_path)

        imports_df = build_daily_net_imports(silver_flows_df)
        write_delta(imports_df, f"{config.data_root}/gold/daily_net_imports", ["date"])

        exports_df = build_daily_net_exports(silver_flows_df)
        write_delta(exports_df, f"{config.data_root}/gold/daily_net_exports", ["date"])
