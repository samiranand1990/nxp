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


def _iter_sources(mix: dict):
    """Yield (energy_source, production_mw), flattening nested storage charge/discharge
    and skipping the zone-level `flows` (import/export totals, not a production source)."""
    for source, value in mix.items():
        if source == "flows":
            continue
        if isinstance(value, dict):
            for sub_key, sub_val in value.items():
                if sub_val is not None:
                    yield f"{source}_{sub_key}", sub_val
        elif value is not None:
            yield source, value


def transform_electricity_mix(spark: SparkSession, bronze_records: list[dict]) -> DataFrame:
    """Flatten raw electricity-mix bronze records into a typed, deduplicated Silver DataFrame."""
    rows = []
    for record in bronze_records:
        payload = record["payload"]
        zone = payload["zone"]
        for entry in payload["history"]:
            dt = entry["datetime"]
            for energy_source, production_mw in _iter_sources(entry["mix"]):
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
