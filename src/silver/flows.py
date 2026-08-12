from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

RAW_SCHEMA = StructType(
    [
        StructField("zone1", StringType(), False),
        StructField("zone2", StringType(), False),
        StructField("datetime", StringType(), False),
        StructField("net_flow_mw", DoubleType(), False),
        StructField("source_url", StringType(), True),
        StructField("ingestion_timestamp", StringType(), True),
    ]
)


def transform_electricity_flows(spark: SparkSession, bronze_records: list[dict]) -> DataFrame:
    """Flatten raw electricity-flows bronze records into a typed, deduplicated Silver DataFrame."""
    rows = [
        Row(
            zone1=record["payload"]["zone1"],
            zone2=record["payload"]["zone2"],
            datetime=record["payload"]["datetime"],
            net_flow_mw=float(record["payload"]["netFlow"]),
            source_url=record.get("source_url"),
            ingestion_timestamp=record.get("ingestion_timestamp"),
        )
        for record in bronze_records
    ]

    df = spark.createDataFrame(rows, schema=RAW_SCHEMA)
    df = df.withColumn("datetime", df["datetime"].cast(TimestampType()))
    df = df.withColumn("ingestion_timestamp", df["ingestion_timestamp"].cast(TimestampType()))
    return df.dropDuplicates(["zone1", "zone2", "datetime"])
