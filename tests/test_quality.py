import pytest

from src.common.quality import (
    DataQualityError,
    check_gold_daily_mix,
    check_silver_electricity_mix,
)
from src.gold.daily_mix import build_daily_relative_mix
from src.silver.mix import RAW_SCHEMA


def test_check_silver_electricity_mix_passes_for_valid_data(spark):
    df = spark.createDataFrame(
        [("FR", "2026-08-11T10:00:00", "nuclear", 45000.0, "src", "2026-08-11T10:30:00")],
        schema=RAW_SCHEMA,
    )
    df = df.withColumn("datetime", df["datetime"].cast("timestamp"))

    check_silver_electricity_mix(df)  # should not raise


def test_check_silver_electricity_mix_rejects_negative_production(spark):
    df = spark.createDataFrame(
        [("FR", "2026-08-11T10:00:00", "nuclear", -5.0, "src", "2026-08-11T10:30:00")],
        schema=RAW_SCHEMA,
    )
    df = df.withColumn("datetime", df["datetime"].cast("timestamp"))

    with pytest.raises(DataQualityError):
        check_silver_electricity_mix(df)


def test_check_gold_daily_mix_rejects_percentage_out_of_range(spark):
    df = spark.createDataFrame(
        [("2026-08-11", "FR", "nuclear", 150.0, "2026-08-11T10:00:00")],
        ["date", "zone", "energy_source", "percentage", "reference_timestamp"],
    )
    df = df.withColumn("date", df["date"].cast("date"))
    df = df.withColumn("reference_timestamp", df["reference_timestamp"].cast("timestamp"))

    with pytest.raises(DataQualityError):
        check_gold_daily_mix(df)


def test_check_gold_daily_mix_passes_for_real_aggregation_output(spark):
    rows = [
        ("FR", "2026-08-11T08:00:00", "nuclear", 300.0, "src", "2026-08-11T10:30:00"),
        ("FR", "2026-08-11T08:00:00", "wind", 100.0, "src", "2026-08-11T10:30:00"),
    ]
    silver_df = spark.createDataFrame(rows, schema=RAW_SCHEMA)
    silver_df = silver_df.withColumn("datetime", silver_df["datetime"].cast("timestamp"))

    gold_df = build_daily_relative_mix(silver_df)
    check_gold_daily_mix(gold_df)  # should not raise
