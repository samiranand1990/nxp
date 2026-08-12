from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

RAW_SCHEMA = StructType(
    [
        StructField("zone1", StringType(), False),
        StructField("zone2", StringType(), False),
        StructField("direction", StringType(), False),
        StructField("datetime", StringType(), False),
        StructField("net_flow_mw", DoubleType(), False),
        StructField("source_url", StringType(), True),
        StructField("ingestion_timestamp", StringType(), True),
    ]
)


def transform_electricity_flows(spark: SparkSession, bronze_records: list[dict]) -> DataFrame:
    """Flatten raw electricity-flows bronze records into a typed, deduplicated Silver DataFrame.

    Each entry lists `import` (neighbor -> zone) and `export` (zone -> neighbor) MW by neighbor
    zone; both are exploded into one row per (direction, neighbor).
    """
    rows = []
    for record in bronze_records:
        payload = record["payload"]
        zone = payload["zone"]
        for entry in payload["history"]:
            dt = entry["datetime"]
            for neighbor, net_flow_mw in entry.get("import", {}).items():
                if net_flow_mw is None:
                    continue
                rows.append(
                    Row(
                        zone1=neighbor,
                        zone2=zone,
                        direction="import",
                        datetime=dt,
                        net_flow_mw=float(net_flow_mw),
                        source_url=record.get("source_url"),
                        ingestion_timestamp=record.get("ingestion_timestamp"),
                    )
                )
            for neighbor, net_flow_mw in entry.get("export", {}).items():
                if net_flow_mw is None:
                    continue
                rows.append(
                    Row(
                        zone1=zone,
                        zone2=neighbor,
                        direction="export",
                        datetime=dt,
                        net_flow_mw=float(net_flow_mw),
                        source_url=record.get("source_url"),
                        ingestion_timestamp=record.get("ingestion_timestamp"),
                    )
                )

    df = spark.createDataFrame(rows, schema=RAW_SCHEMA)
    df = df.withColumn("datetime", df["datetime"].cast(TimestampType()))
    df = df.withColumn("ingestion_timestamp", df["ingestion_timestamp"].cast(TimestampType()))
    return df.dropDuplicates(["zone1", "zone2", "direction", "datetime"])
