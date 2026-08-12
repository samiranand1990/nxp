import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

os.environ["TZ"] = "UTC"


def get_spark(app_name: str = "electricity-maps-etl") -> SparkSession:
    """Build a local SparkSession with Delta Lake configured.

    Data paths (`Config.data_root`) may point at S3 (e.g. `s3a://bucket/prefix`) instead
    of a local directory; Spark resolves the filesystem from the URI scheme. S3 access
    additionally requires `org.apache.hadoop:hadoop-aws` on the classpath and standard
    AWS credentials (env vars / `~/.aws/credentials` / instance profile) — not bundled
    here since this project runs locally by default.
    """
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.executor.extraJavaOptions", "-Duser.timezone=UTC")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()
