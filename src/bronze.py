"""
BRONZE layer: raw ingestion.

Responsibility: land the source data into the lakehouse *as-is*, but with
ingestion metadata added. No business logic, no filtering, no dedup. Bronze is
the immutable, replayable record of "what arrived".

Key ideas to explain in an interview:
- Bronze = schema-on-read + provenance columns (_ingest_ts, _source_file).
- We DON'T drop bad records here - that's the silver layer's job. Bronze stays
  faithful to the source so we can always reprocess.
- On Databricks the batch read below would typically be Auto Loader
  (cloudFiles) for incremental, exactly-once file ingestion. The commented
  block shows that form.
"""

from pyspark.sql import functions as F

from conf import config
from src.spark_utils import get_spark, write_table


def ingest_events(spark):
    src = f"{config.RAW_PATH}/events"

    # --- Batch read (portable, used locally + in CI) ---
    df = (
        spark.read.option("recursiveFileLookup", "true")
        .json(src)
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )

    # --- Auto Loader form (Databricks streaming ingestion) ---
    # df = (spark.readStream.format("cloudFiles")
    #         .option("cloudFiles.format", "json")
    #         .option("cloudFiles.schemaLocation", f"{config.CHECKPOINT_PATH}/events_schema")
    #         .load(src)
    #         .withColumn("_ingest_ts", F.current_timestamp())
    #         .withColumn("_source_file", F.input_file_name()))

    write_table(df, f"{config.BRONZE_PATH}/events", mode="overwrite")
    count = df.count()
    print(f"[bronze] events ingested: {count}")
    return count


def ingest_players(spark):
    src = f"{config.RAW_PATH}/players"
    df = (
        spark.read.option("recursiveFileLookup", "true")
        .json(src)
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )
    write_table(df, f"{config.BRONZE_PATH}/players", mode="overwrite")
    count = df.count()
    print(f"[bronze] player snapshots ingested: {count}")
    return count


def main():
    spark = get_spark("bronze-ingest")
    ingest_events(spark)
    ingest_players(spark)


if __name__ == "__main__":
    main()
