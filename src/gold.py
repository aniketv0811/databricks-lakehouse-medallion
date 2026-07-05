"""
GOLD layer: business-level star schema + aggregates for BI/analytics.

Consumes silver.events_clean (fact source) and silver.dim_player (SCD2 dim) to
produce tables an analyst or dashboard would query directly.

Tables built:
- fact_gameplay        : one row per clean event, joined to the *correct
                         historical* player version via SCD2 (point-in-time join).
- dim_player           : (already built in silver; surfaced here conceptually)
- agg_daily_active     : DAU + revenue per day per country (headline metrics).
- agg_player_ltv       : lifetime purchase value + event counts per player.

The point-in-time join is the payoff of SCD2 and a strong interview point:
each event is attributed to the player's tier/country *as it was on the event
date*, not their current values - which is what makes revenue attribution
historically accurate.
"""

from pyspark.sql import functions as F

from conf import config
from src.spark_utils import get_spark, read_table, write_table


def build_fact_gameplay(spark):
    events = read_table(spark, f"{config.SILVER_PATH}/events_clean")
    dim = read_table(spark, f"{config.SILVER_PATH}/dim_player")

    # Point-in-time join: match each event to the player version effective on the
    # event_date. This is the SCD2 range join.
    joined = (
        events.alias("e")
        .join(
            dim.alias("d"),
            (F.col("e.player_id") == F.col("d.player_id"))
            & (F.col("e.event_date") >= F.col("d.effective_from"))
            & (F.col("e.event_date") <= F.col("d.effective_to")),
            "left",
        )
        .select(
            "e.event_id", "e.player_id", "e.event_type", "e.platform",
            "e.event_ts", "e.event_date", "e.amount_usd",
            F.col("e.country").alias("event_country"),
            F.col("d.subscription_tier").alias("tier_at_event"),
            F.col("d.country").alias("player_country_at_event"),
            F.col("d.surrogate_key").alias("player_sk"),
        )
    )
    write_table(joined, f"{config.GOLD_PATH}/fact_gameplay",
                mode="overwrite", partition_by="event_date")
    print(f"[gold] fact_gameplay rows: {joined.count()}")
    return joined


def build_agg_daily_active(spark):
    fact = read_table(spark, f"{config.GOLD_PATH}/fact_gameplay")
    agg = (
        fact.groupBy("event_date", "event_country")
        .agg(
            F.countDistinct("player_id").alias("dau"),
            F.sum("amount_usd").alias("revenue_usd"),
            F.count("*").alias("event_count"),
        )
        .orderBy("event_date", "event_country")
    )
    write_table(agg, f"{config.GOLD_PATH}/agg_daily_active", mode="overwrite")
    print(f"[gold] agg_daily_active rows: {agg.count()}")
    return agg


def build_agg_player_ltv(spark):
    fact = read_table(spark, f"{config.GOLD_PATH}/fact_gameplay")
    agg = (
        fact.groupBy("player_id")
        .agg(
            F.sum("amount_usd").alias("lifetime_revenue_usd"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
            F.count("*").alias("total_events"),
            F.min("event_date").alias("first_seen"),
            F.max("event_date").alias("last_seen"),
        )
    )
    write_table(agg, f"{config.GOLD_PATH}/agg_player_ltv", mode="overwrite")
    print(f"[gold] agg_player_ltv rows: {agg.count()}")
    return agg


def main():
    spark = get_spark("gold-build")
    build_fact_gameplay(spark)
    build_agg_daily_active(spark)
    build_agg_player_ltv(spark)


if __name__ == "__main__":
    main()
