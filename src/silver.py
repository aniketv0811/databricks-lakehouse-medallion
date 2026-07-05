"""
SILVER layer: cleanse, validate, deduplicate, and build SCD Type 2 dimension.

This is the heart of the project and the richest interview material. Three
distinct pieces of engineering live here:

1. DATA QUALITY + QUARANTINE (events)
   - Enforce not-null keys, valid enums, non-negative amounts, parseable ts.
   - Good rows -> silver.events_clean ; bad rows -> quarantine (not discarded).
   - Compute a bad-record ratio and fail loudly if it breaches a threshold.
     (This mirrors the AWS Glue Data Quality + quarantine pattern from my prod
      work - same idea, expressed in Spark.)

2. DEDUPLICATION (events)
   - Events can be re-delivered (at-least-once sources). Keep exactly one row
     per event_id, the latest by ingest time, using ROW_NUMBER().

3. SCD TYPE 2 (players dimension)
   - Track history of player attribute changes with effective_from / effective_to
     / is_current. Implemented with Delta MERGE on Databricks; a portable
     DataFrame implementation is used when Delta isn't available so the logic is
     testable anywhere.
"""

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from conf import config
from src.spark_utils import get_spark, read_table, write_table


# ---------------------------------------------------------------------------
# 1 + 2 : Events -> clean, quarantined, deduplicated
# ---------------------------------------------------------------------------
def build_silver_events(spark):
    bronze = read_table(spark, f"{config.BRONZE_PATH}/events")

    # Parse timestamp; invalid strings become null and get flagged.
    parsed = bronze.withColumn(
        "event_ts_parsed", F.to_timestamp("event_ts", "yyyy-MM-dd HH:mm:ss")
    )

    # Build a validity flag with a human-readable reason for quarantine triage.
    reason = (
        F.when(F.col("player_id").isNull(), F.lit("null_player_id"))
        .when(~F.col("event_type").isin(config.VALID_EVENT_TYPES), F.lit("bad_event_type"))
        .when(~F.col("platform").isin(config.VALID_PLATFORMS), F.lit("bad_platform"))
        .when(F.col("amount_usd") < 0, F.lit("negative_amount"))
        .when(F.col("event_ts_parsed").isNull(), F.lit("unparseable_ts"))
        .otherwise(F.lit(None))
    )
    flagged = parsed.withColumn("_dq_reason", reason)

    good = flagged.filter(F.col("_dq_reason").isNull()).drop("_dq_reason")
    bad = flagged.filter(F.col("_dq_reason").isNotNull())

    total = flagged.count()
    bad_count = bad.count()
    ratio = (bad_count / total) if total else 0.0
    print(f"[silver] events DQ: total={total} bad={bad_count} ratio={ratio:.3f}")

    # Persist quarantine for observability (like the SNS-alerted quarantine bucket
    # in my Glue pipelines - here we just land it and could alert on ratio).
    if bad_count:
        write_table(bad, config.QUARANTINE_PATH, mode="overwrite")

    if ratio > config.MAX_BAD_RECORD_RATIO:
        # In production this is where an SNS/Slack alert fires and the run fails.
        raise ValueError(
            f"Bad-record ratio {ratio:.3f} exceeds threshold "
            f"{config.MAX_BAD_RECORD_RATIO}. Failing run; check quarantine."
        )

    # Deduplicate: keep latest row per event_id by ingest time.
    w = Window.partitionBy("event_id").orderBy(F.col("_ingest_ts").desc())
    deduped = (
        good.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    # Final silver shape: typed, partitioned by event date for pruning.
    silver = (
        deduped.withColumn("event_date", F.to_date("event_ts_parsed"))
        .select(
            "event_id", "player_id", "event_type", "platform",
            F.col("event_ts_parsed").alias("event_ts"),
            "session_id", "amount_usd", "country", "event_date",
        )
    )
    write_table(silver, f"{config.SILVER_PATH}/events_clean",
                mode="overwrite", partition_by="event_date")
    print(f"[silver] events_clean rows: {silver.count()}")
    return silver


# ---------------------------------------------------------------------------
# 3 : Player dimension -> SCD Type 2
# ---------------------------------------------------------------------------
SCD_TRACKED_COLS = ["username", "country", "subscription_tier"]


def _latest_snapshot(spark):
    """Collapse the bronze player snapshots to the most recent row per player."""
    players = read_table(spark, f"{config.BRONZE_PATH}/players")
    w = Window.partitionBy("player_id").orderBy(F.col("snapshot_date").desc())
    return (
        players.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "_ingest_ts", "_source_file")
    )


def build_scd2_players_portable(spark):
    """
    Portable SCD2 build (no Delta required) - rebuilds full history from all
    snapshots. Great for tests and for explaining the *mechanics* of SCD2.

    For each player, walk snapshots in date order; whenever a tracked attribute
    changes vs the previous kept version, close the old version (effective_to =
    new snapshot date - 1, is_current = false) and open a new one.
    """
    players = read_table(spark, f"{config.BRONZE_PATH}/players") \
        .drop("_ingest_ts", "_source_file")

    # Hash of tracked columns to detect change cheaply.
    attr_hash = F.sha2(F.concat_ws("||", *[F.col(c) for c in SCD_TRACKED_COLS]), 256)
    snaps = players.withColumn("_attr_hash", attr_hash) \
        .withColumn("snapshot_date", F.to_date("snapshot_date"))

    w = Window.partitionBy("player_id").orderBy("snapshot_date")
    prev_hash = F.lag("_attr_hash").over(w)

    # A "change point" is the first snapshot or any snapshot whose hash differs
    # from the previous one. Only change points become new SCD2 versions.
    change = snaps.withColumn("_prev_hash", prev_hash) \
        .withColumn(
            "_is_change",
            (F.col("_prev_hash").isNull()) | (F.col("_prev_hash") != F.col("_attr_hash")),
        ) \
        .filter(F.col("_is_change"))

    # effective_to = day before the next version's effective_from; open-ended for current.
    w2 = Window.partitionBy("player_id").orderBy("snapshot_date")
    next_from = F.lead("snapshot_date").over(w2)
    scd2 = (
        change
        .withColumn("effective_from", F.col("snapshot_date"))
        .withColumn("effective_to",
                    F.when(next_from.isNull(), F.lit("9999-12-31").cast("date"))
                     .otherwise(F.date_sub(next_from, 1)))
        .withColumn("is_current", F.col("effective_to") == F.lit("9999-12-31").cast("date"))
        .withColumn("surrogate_key",
                    F.sha2(F.concat_ws("||", "player_id",
                                       F.col("effective_from").cast("string")), 256))
        .select("surrogate_key", "player_id", *SCD_TRACKED_COLS,
                "effective_from", "effective_to", "is_current")
    )
    write_table(scd2, f"{config.SILVER_PATH}/dim_player", mode="overwrite")
    print(f"[silver] dim_player (SCD2) versions: {scd2.count()}")
    return scd2


def build_scd2_players_merge(spark):
    """
    Production SCD2 using Delta MERGE (incremental). This is what actually runs on
    Databricks. Requires delta-spark. Kept separate so the portable version can
    run in CI.

    The two-step Delta pattern:
      Step 1: close out changed current rows (set effective_to + is_current=false)
      Step 2: insert the new current version for changed/new players
    """
    from delta.tables import DeltaTable  # noqa: local import so CI without delta still works

    target_path = f"{config.SILVER_PATH}/dim_player"
    updates = _latest_snapshot(spark) \
        .withColumn("snapshot_date", F.to_date("snapshot_date"))

    attr_hash = F.sha2(F.concat_ws("||", *[F.col(c) for c in SCD_TRACKED_COLS]), 256)
    updates = updates.withColumn("_attr_hash", attr_hash)

    # First run: table doesn't exist -> seed it.
    if not DeltaTable.isDeltaTable(spark, target_path):
        seed = (
            updates
            .withColumn("effective_from", F.col("snapshot_date"))
            .withColumn("effective_to", F.lit("9999-12-31").cast("date"))
            .withColumn("is_current", F.lit(True))
            .withColumn("surrogate_key",
                        F.sha2(F.concat_ws("||", "player_id",
                                           F.col("effective_from").cast("string")), 256))
            .select("surrogate_key", "player_id", *SCD_TRACKED_COLS,
                    "effective_from", "effective_to", "is_current", "_attr_hash")
        )
        write_table(seed, target_path, mode="overwrite")
        print("[silver] dim_player seeded (first run)")
        return

    dim = DeltaTable.forPath(spark, target_path)
    current = dim.toDF().filter("is_current = true").select(
        "player_id", F.col("_attr_hash").alias("cur_hash"))

    # Players whose tracked attributes changed vs current version.
    changed = (
        updates.join(current, "player_id", "left")
        .filter(F.col("cur_hash").isNull() | (F.col("cur_hash") != F.col("_attr_hash")))
    )

    # Step 1: expire old current rows for changed players.
    (dim.alias("t")
        .merge(changed.alias("s"), "t.player_id = s.player_id AND t.is_current = true")
        .whenMatchedUpdate(set={
            "is_current": F.lit(False),
            "effective_to": F.date_sub(F.col("s.snapshot_date"), 1),
        })
        .execute())

    # Step 2: insert new current versions.
    new_versions = (
        changed
        .withColumn("effective_from", F.col("snapshot_date"))
        .withColumn("effective_to", F.lit("9999-12-31").cast("date"))
        .withColumn("is_current", F.lit(True))
        .withColumn("surrogate_key",
                    F.sha2(F.concat_ws("||", "player_id",
                                       F.col("effective_from").cast("string")), 256))
        .select("surrogate_key", "player_id", *SCD_TRACKED_COLS,
                "effective_from", "effective_to", "is_current", "_attr_hash")
    )
    new_versions.write.format("delta").mode("append").save(target_path)
    print(f"[silver] dim_player SCD2 merged: {new_versions.count()} new versions")


def main():
    spark = get_spark("silver-build")
    build_silver_events(spark)
    if config.USE_DELTA:
        build_scd2_players_merge(spark)
    else:
        build_scd2_players_portable(spark)


if __name__ == "__main__":
    main()
