from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

RAW_SCHEMA = StructType(
    [
        StructField("zone", StringType(), False),
        StructField("datetime", StringType(), False),
        StructField("energy_source", StringType(), False),
        StructField("production_mw", DoubleType(), False),
        StructField("source_url", StringType(), True),
        StructField("ingestion_timestamp", StringType(), True),
    ]
)


def transform_electricity_mix(spark: SparkSession, bronze_records: list[dict]) -> DataFrame:
    """Flatten raw electricity-mix bronze records into a typed, deduplicated Silver DataFrame."""
    rows = []
    for record in bronze_records:
        payload = record["payload"]
        zone = payload["zone"]
        dt = payload["datetime"]
        for energy_source, production_mw in payload["powerProductionBreakdown"].items():
            if production_mw is None:
                continue
            rows.append(
                Row(
                    zone=zone,
                    datetime=dt,
                    energy_source=energy_source,
                    production_mw=float(production_mw),
                    source_url=record.get("source_url"),
                    ingestion_timestamp=record.get("ingestion_timestamp"),
                )
            )

    df = spark.createDataFrame(rows, schema=RAW_SCHEMA)
    df = df.withColumn("datetime", df["datetime"].cast(TimestampType()))
    df = df.withColumn("ingestion_timestamp", df["ingestion_timestamp"].cast(TimestampType()))
    return df.dropDuplicates(["zone", "datetime", "energy_source"])
