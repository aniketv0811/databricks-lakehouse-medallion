# Databricks notebook source
# MAGIC %md
# MAGIC # Gaming Lakehouse — End-to-End Medallion Pipeline
# MAGIC
# MAGIC This notebook runs the full **bronze → silver → gold** flow on Databricks using
# MAGIC **Delta Lake**. It mirrors the modular code in `/src` but in notebook form so it
# MAGIC can be attached to a **Databricks Workflow** (one task per section) or run top-to-bottom.
# MAGIC
# MAGIC **Architecture**
# MAGIC - **Bronze**: raw ingest (Auto Loader / batch) + provenance columns
# MAGIC - **Silver**: data-quality + quarantine, dedup, and **SCD Type 2** player dimension via Delta `MERGE`
# MAGIC - **Gold**: star-schema `fact_gameplay` (point-in-time SCD2 join) + daily-active & LTV aggregates

# COMMAND ----------

# MAGIC %md ## 0. Config

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

LAKE_ROOT = "dbfs:/FileStore/gaming_lakehouse"
RAW, BRONZE, SILVER, GOLD, QUAR = (f"{LAKE_ROOT}/{x}" for x in
                                   ["raw", "bronze", "silver", "gold", "quarantine"])
VALID_EVENT_TYPES = ["login", "logout", "purchase", "level_up", "match_start", "match_end"]
VALID_PLATFORMS = ["android", "ios", "web"]
SCD_COLS = ["username", "country", "subscription_tier"]
MAX_BAD_RATIO = 0.05

# COMMAND ----------

# MAGIC %md ## 1. Bronze — raw ingestion with Auto Loader
# MAGIC In production, `cloudFiles` gives incremental, exactly-once file ingestion.
# MAGIC Swap `.read` for the streaming block when running continuously.

# COMMAND ----------

events_bronze = (spark.read.option("recursiveFileLookup", "true").json(f"{RAW}/events")
                 .withColumn("_ingest_ts", F.current_timestamp())
                 .withColumn("_source_file", F.input_file_name()))
events_bronze.write.format("delta").mode("overwrite").save(f"{BRONZE}/events")

players_bronze = (spark.read.option("recursiveFileLookup", "true").json(f"{RAW}/players")
                  .withColumn("_ingest_ts", F.current_timestamp())
                  .withColumn("_source_file", F.input_file_name()))
players_bronze.write.format("delta").mode("overwrite").save(f"{BRONZE}/players")

# Auto Loader form (streaming):
# events_stream = (spark.readStream.format("cloudFiles")
#     .option("cloudFiles.format", "json")
#     .option("cloudFiles.schemaLocation", f"{LAKE_ROOT}/_schema/events")
#     .load(f"{RAW}/events"))

# COMMAND ----------

# MAGIC %md ## 2. Silver — DQ + quarantine + dedup

# COMMAND ----------

bronze = spark.read.format("delta").load(f"{BRONZE}/events") \
    .withColumn("event_ts_parsed", F.to_timestamp("event_ts", "yyyy-MM-dd HH:mm:ss"))

reason = (F.when(F.col("player_id").isNull(), "null_player_id")
          .when(~F.col("event_type").isin(VALID_EVENT_TYPES), "bad_event_type")
          .when(~F.col("platform").isin(VALID_PLATFORMS), "bad_platform")
          .when(F.col("amount_usd") < 0, "negative_amount")
          .when(F.col("event_ts_parsed").isNull(), "unparseable_ts")
          .otherwise(None))
flagged = bronze.withColumn("_dq_reason", reason)

good = flagged.filter(F.col("_dq_reason").isNull())
bad = flagged.filter(F.col("_dq_reason").isNotNull())

total, bad_n = flagged.count(), bad.count()
ratio = bad_n / total if total else 0
print(f"DQ: total={total} bad={bad_n} ratio={ratio:.3f}")
bad.write.format("delta").mode("overwrite").save(QUAR)
if ratio > MAX_BAD_RATIO:
    dbutils.notebook.exit(f"FAIL: bad ratio {ratio:.3f} > {MAX_BAD_RATIO}")  # noqa: F821

w = Window.partitionBy("event_id").orderBy(F.col("_ingest_ts").desc())
silver_events = (good.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
                 .withColumn("event_date", F.to_date("event_ts_parsed"))
                 .select("event_id", "player_id", "event_type", "platform",
                         F.col("event_ts_parsed").alias("event_ts"),
                         "session_id", "amount_usd", "country", "event_date"))
silver_events.write.format("delta").mode("overwrite") \
    .partitionBy("event_date").save(f"{SILVER}/events_clean")

# COMMAND ----------

# MAGIC %md ## 3. Silver — SCD Type 2 player dimension via Delta MERGE
# MAGIC Two-step pattern: **expire** changed current rows, then **insert** new versions.

# COMMAND ----------

w2 = Window.partitionBy("player_id").orderBy(F.col("snapshot_date").desc())
updates = (spark.read.format("delta").load(f"{BRONZE}/players")
           .withColumn("_rn", F.row_number().over(w2)).filter("_rn = 1")
           .withColumn("snapshot_date", F.to_date("snapshot_date"))
           .withColumn("_attr_hash",
                       F.sha2(F.concat_ws("||", *[F.col(c) for c in SCD_COLS]), 256)))

target = f"{SILVER}/dim_player"
if not DeltaTable.isDeltaTable(spark, target):
    seed = (updates
            .withColumn("effective_from", F.col("snapshot_date"))
            .withColumn("effective_to", F.lit("9999-12-31").cast("date"))
            .withColumn("is_current", F.lit(True))
            .withColumn("surrogate_key",
                        F.sha2(F.concat_ws("||", "player_id",
                                           F.col("effective_from").cast("string")), 256)))
    seed.write.format("delta").mode("overwrite").save(target)
else:
    dim = DeltaTable.forPath(spark, target)
    cur = dim.toDF().filter("is_current = true").select(
        "player_id", F.col("_attr_hash").alias("cur_hash"))
    changed = (updates.join(cur, "player_id", "left")
               .filter(F.col("cur_hash").isNull() | (F.col("cur_hash") != F.col("_attr_hash"))))

    (dim.alias("t")
        .merge(changed.alias("s"), "t.player_id = s.player_id AND t.is_current = true")
        .whenMatchedUpdate(set={"is_current": F.lit(False),
                                "effective_to": F.date_sub(F.col("s.snapshot_date"), 1)})
        .execute())

    new_v = (changed
             .withColumn("effective_from", F.col("snapshot_date"))
             .withColumn("effective_to", F.lit("9999-12-31").cast("date"))
             .withColumn("is_current", F.lit(True))
             .withColumn("surrogate_key",
                         F.sha2(F.concat_ws("||", "player_id",
                                            F.col("effective_from").cast("string")), 256)))
    new_v.write.format("delta").mode("append").save(target)

# COMMAND ----------

# MAGIC %md ## 4. Gold — star schema + aggregates (point-in-time SCD2 join)

# COMMAND ----------

events = spark.read.format("delta").load(f"{SILVER}/events_clean")
dim = spark.read.format("delta").load(f"{SILVER}/dim_player")

fact = (events.alias("e").join(dim.alias("d"),
        (F.col("e.player_id") == F.col("d.player_id"))
        & (F.col("e.event_date") >= F.col("d.effective_from"))
        & (F.col("e.event_date") <= F.col("d.effective_to")), "left")
        .select("e.event_id", "e.player_id", "e.event_type", "e.platform",
                "e.event_ts", "e.event_date", "e.amount_usd",
                F.col("e.country").alias("event_country"),
                F.col("d.subscription_tier").alias("tier_at_event"),
                F.col("d.surrogate_key").alias("player_sk")))
fact.write.format("delta").mode("overwrite").partitionBy("event_date").save(f"{GOLD}/fact_gameplay")

daily = (fact.groupBy("event_date", "event_country")
         .agg(F.countDistinct("player_id").alias("dau"),
              F.sum("amount_usd").alias("revenue_usd"),
              F.count("*").alias("event_count")))
daily.write.format("delta").mode("overwrite").save(f"{GOLD}/agg_daily_active")

# COMMAND ----------

# MAGIC %md ## 5. Optimize (performance)
# MAGIC `OPTIMIZE` compacts small files; `ZORDER` co-locates by high-cardinality
# MAGIC filter columns to speed selective queries.

# COMMAND ----------

spark.sql(f"OPTIMIZE delta.`{GOLD}/fact_gameplay` ZORDER BY (player_id)")
spark.sql(f"OPTIMIZE delta.`{SILVER}/events_clean` ZORDER BY (player_id)")
# spark.sql(f"VACUUM delta.`{GOLD}/fact_gameplay` RETAIN 168 HOURS")

# COMMAND ----------

# MAGIC %md ## 6. Sample analytics queries

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Top revenue days by country
# MAGIC SELECT event_date, event_country, dau, ROUND(revenue_usd, 2) AS revenue_usd
# MAGIC FROM delta.`dbfs:/FileStore/gaming_lakehouse/gold/agg_daily_active`
# MAGIC ORDER BY revenue_usd DESC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SCD2 history for one player (shows tier changes over time)
# MAGIC SELECT player_id, subscription_tier, country, effective_from, effective_to, is_current
# MAGIC FROM delta.`dbfs:/FileStore/gaming_lakehouse/silver/dim_player`
# MAGIC WHERE player_id = 'P00000' ORDER BY effective_from;
