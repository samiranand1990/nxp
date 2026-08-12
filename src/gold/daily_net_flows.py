from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _build_daily_net_flow(silver_flows_df: DataFrame, direction: str) -> DataFrame:
    """Aggregate hourly MW readings for one flow direction into daily net MWh by zone pair.

    Each Silver row is an hourly-average MW reading; summing a day's hourly readings
    approximates that day's total MWh.
    """
    return (
        silver_flows_df.filter(F.col("direction") == direction)
        .groupBy(
            F.to_date("datetime").alias("date"),
            F.col("zone1").alias("source_zone"),
            F.col("zone2").alias("destination_zone"),
        )
        .agg(
            F.sum("net_flow_mw").alias("net_mwh"),
            F.max("datetime").alias("reference_timestamp"),
        )
    )


def build_daily_net_imports(silver_flows_df: DataFrame) -> DataFrame:
    """Daily Net Import (net MWh, by source zone -> France)."""
    return _build_daily_net_flow(silver_flows_df, "import")


def build_daily_net_exports(silver_flows_df: DataFrame) -> DataFrame:
    """Daily Net Export (net MWh, by destination zone <- France)."""
    return _build_daily_net_flow(silver_flows_df, "export")
