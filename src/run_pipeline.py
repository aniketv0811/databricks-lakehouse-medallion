"""
End-to-end pipeline runner.

Runs the full medallion flow in order:
    generate (optional) -> bronze -> silver -> gold

On Databricks each of these would be a task in a Databricks Workflow (Jobs),
with the notebooks wired as dependencies. Locally we just call them in sequence.
"""

import sys

from conf import config
from src import bronze, silver, gold, generate_data
from src.spark_utils import get_spark


def run(generate: bool = True):
    if generate:
        print("=== STEP 0: generate synthetic raw data ===")
        generate_data.main()

    spark = get_spark("lakehouse-e2e")

    print("=== STEP 1: BRONZE ===")
    bronze.ingest_events(spark)
    bronze.ingest_players(spark)

    print("=== STEP 2: SILVER ===")
    silver.build_silver_events(spark)
    if config.USE_DELTA:
        silver.build_scd2_players_merge(spark)
    else:
        silver.build_scd2_players_portable(spark)

    print("=== STEP 3: GOLD ===")
    gold.build_fact_gameplay(spark)
    gold.build_agg_daily_active(spark)
    gold.build_agg_player_ltv(spark)

    print("=== DONE ===")
    print(f"Lakehouse root: {config.LAKE_ROOT}")


if __name__ == "__main__":
    gen = "--no-generate" not in sys.argv
    run(generate=gen)
