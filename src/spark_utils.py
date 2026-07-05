"""
Spark session + read/write helpers that abstract over Delta vs Parquet.

Why this matters (and why it's a good interview talking point):
On Databricks the medallion tables are Delta. But to make the project runnable
by anyone (and testable in CI without a Databricks account) we let the same code
fall back to Parquet locally. The pipeline logic - transformations, DQ, SCD2 -
is identical; only the storage format switches. This mirrors how real teams keep
notebooks portable between local dev and the workspace.
"""

from pyspark.sql import SparkSession

from conf import config


def get_spark(app_name: str = "gaming-lakehouse") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", "8")  # small for local; tune up in prod
        .config("spark.sql.session.timeZone", "UTC")
    )

    if config.USE_DELTA:
        # Delta Lake configuration (delta-spark must be installed / on Databricks)
        builder = (
            builder
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
        )

    return builder.getOrCreate()


def write_table(df, path: str, mode: str = "overwrite", partition_by=None):
    """Write a DataFrame as Delta (prod) or Parquet (local fallback)."""
    fmt = "delta" if config.USE_DELTA else "parquet"
    writer = df.write.format(fmt).mode(mode)
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.save(path)


def read_table(spark, path: str):
    fmt = "delta" if config.USE_DELTA else "parquet"
    return spark.read.format(fmt).load(path)
