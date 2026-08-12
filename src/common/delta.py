from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


def write_delta(df: DataFrame, path: str, partition_cols: list[str]) -> None:
    (
        df.write.format("delta")
        .mode("overwrite")
        .partitionBy(*partition_cols)
        .option("overwriteSchema", "true")
        .save(path)
    )


def upsert_delta(
    spark: SparkSession,
    df: DataFrame,
    path: str,
    partition_cols: list[str],
    merge_keys: list[str],
) -> None:
    """Append new rows incrementally, deduplicating against existing rows by `merge_keys`."""
    if DeltaTable.isDeltaTable(spark, path):
        target = DeltaTable.forPath(spark, path)
        condition = " AND ".join(f"target.{key} = source.{key}" for key in merge_keys)
        (
            target.alias("target")
            .merge(df.alias("source"), condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        df.write.format("delta").partitionBy(*partition_cols).save(path)
