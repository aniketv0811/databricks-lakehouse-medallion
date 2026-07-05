"""
Tests for the core lakehouse logic: data quality filtering and SCD Type 2.

These run on a local Spark session with Parquet (no Delta / Databricks needed),
which is exactly why the pipeline was written to be storage-agnostic. Run with:

    pytest -q
"""

import os
import shutil
import tempfile

import pytest
from pyspark.sql import functions as F


@pytest.fixture(scope="session")
def spark():
    from src.spark_utils import get_spark
    s = get_spark("tests")
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="session", autouse=True)
def lake(tmp_path_factory):
    """Point the lakehouse at a temp dir and generate a small dataset once."""
    root = str(tmp_path_factory.mktemp("lake"))
    os.environ["LAKE_ROOT"] = root
    # Reload config so it picks up the env var
    import importlib
    from conf import config
    importlib.reload(config)
    from src import generate_data
    importlib.reload(generate_data)
    generate_data.main(num_players=50, num_days=3, events_per_day=500)
    yield root
    shutil.rmtree(root, ignore_errors=True)


def test_bronze_preserves_all_rows(spark, lake):
    from src import bronze
    n = bronze.ingest_events(spark)
    # Bronze must be faithful: 3 days * 500 events = 1500, nothing dropped.
    assert n == 1500


def test_silver_quarantines_bad_records(spark, lake):
    from src import bronze, silver
    bronze.ingest_events(spark)
    clean = silver.build_silver_events(spark)
    # All clean rows must have valid event types and non-negative amounts.
    from conf import config
    bad = clean.filter(
        (~F.col("event_type").isin(config.VALID_EVENT_TYPES))
        | (F.col("amount_usd") < 0)
        | F.col("player_id").isNull()
    ).count()
    assert bad == 0


def test_events_are_deduplicated(spark, lake):
    from src import bronze, silver
    bronze.ingest_events(spark)
    clean = silver.build_silver_events(spark)
    dup = (
        clean.groupBy("event_id").count().filter("count > 1").count()
    )
    assert dup == 0


def test_scd2_no_overlapping_intervals(spark, lake):
    """Each player's version intervals must not overlap and must be chronological."""
    from src import bronze, silver
    bronze.ingest_players(spark)
    dim = silver.build_scd2_players_portable(spark)

    from pyspark.sql.window import Window
    w = Window.partitionBy("player_id").orderBy("effective_from")
    with_next = dim.withColumn("next_from", F.lead("effective_from").over(w))
    # For any row that has a next version, effective_to must be strictly before it.
    overlaps = with_next.filter(
        F.col("next_from").isNotNull() & (F.col("effective_to") >= F.col("next_from"))
    ).count()
    assert overlaps == 0


def test_scd2_exactly_one_current_per_player(spark, lake):
    from src import bronze, silver
    bronze.ingest_players(spark)
    dim = silver.build_scd2_players_portable(spark)
    bad = (
        dim.filter("is_current = true")
        .groupBy("player_id").count().filter("count != 1").count()
    )
    assert bad == 0
