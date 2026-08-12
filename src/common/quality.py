import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)


class DataQualityError(Exception):
    pass


def _fail(message: str) -> None:
    logger.error("Data quality check failed: %s", message)
    raise DataQualityError(message)


def check_silver_electricity_mix(df: DataFrame) -> None:
    required_columns = {"zone", "datetime", "energy_source", "production_mw"}
    missing = required_columns - set(df.columns)
    if missing:
        _fail(f"silver electricity_mix missing required columns: {missing}")

    if df.filter(F.col("datetime").isNull()).count() > 0:
        _fail("silver electricity_mix has rows with null datetime")

    if df.filter(F.col("production_mw") < 0).count() > 0:
        _fail("silver electricity_mix has negative production_mw values")

    duplicate_count = (
        df.groupBy("zone", "datetime", "energy_source").count().filter("count > 1").count()
    )
    if duplicate_count > 0:
        _fail(f"silver electricity_mix has {duplicate_count} duplicate business records")


def check_gold_daily_mix(df: DataFrame) -> None:
    required_columns = {"date", "zone", "energy_source", "percentage", "reference_timestamp"}
    missing = required_columns - set(df.columns)
    if missing:
        _fail(f"gold daily_relative_mix missing required columns: {missing}")

    if df.filter(F.col("date").isNull()).count() > 0:
        _fail("gold daily_relative_mix has rows with null date")

    if df.filter(F.col("zone").isNull()).count() > 0:
        _fail("gold daily_relative_mix has rows with null zone")

    if df.filter(F.col("energy_source").isNull()).count() > 0:
        _fail("gold daily_relative_mix has rows with null energy_source")

    out_of_range = df.filter((F.col("percentage") < 0) | (F.col("percentage") > 100)).count()
    if out_of_range > 0:
        _fail(f"gold daily_relative_mix has {out_of_range} rows with percentage outside 0-100")
