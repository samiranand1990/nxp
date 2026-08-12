from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def build_daily_relative_mix(silver_mix_df: DataFrame) -> DataFrame:
    """Aggregate Silver electricity-mix data into daily percentage contribution per energy source."""
    daily = silver_mix_df.groupBy(
        F.to_date("datetime").alias("date"),
        "zone",
        "energy_source",
    ).agg(
        F.sum("production_mw").alias("total_production_mw"),
        F.max("datetime").alias("reference_timestamp"),
    )

    day_zone_total = Window.partitionBy("date", "zone")
    return daily.withColumn(
        "percentage",
        F.round(
            100.0 * F.col("total_production_mw") / F.sum("total_production_mw").over(day_zone_total),
            2,
        ),
    ).select("date", "zone", "energy_source", "percentage", "reference_timestamp")
