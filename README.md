# Gaming Lakehouse — End-to-End Medallion Pipeline (Databricks + Delta Lake)

An end-to-end **lakehouse** pipeline that ingests raw gaming event data and a
slowly-changing player dimension, then refines them through the
**medallion architecture** (bronze → silver → gold) into analytics-ready
star-schema tables. Built with **PySpark**, **Spark SQL**, and **Delta Lake**,
designed to run on **Databricks** and to be fully runnable/testable locally.

> Domain: a mobile gaming platform emitting gameplay telemetry (logins, matches,
> purchases) for millions of players whose attributes (subscription tier, country)
> change over time.

---

## Why this project exists

It demonstrates the patterns a production data engineer is expected to own:

- **Medallion architecture** with clear responsibilities per layer
- **Data quality + quarantine** (bad records isolated, not silently dropped)
- **Deduplication** for at-least-once sources
- **Slowly Changing Dimension Type 2** with `effective_from` / `effective_to` /
  `is_current`, implemented via **Delta `MERGE`** (and a portable pure-Spark version)
- **Point-in-time joins** so facts attribute to the *historically correct*
  dimension version
- **Star schema** gold layer + business aggregates (DAU, revenue, player LTV)
- **Performance**: partitioning, `OPTIMIZE` compaction, `ZORDER`
- **Tested** (pytest) and wired to **CI** (GitHub Actions)

---

## Architecture

```
                 ┌─────────────┐
   raw JSON  →   │   BRONZE    │  land as-is + provenance (_ingest_ts, _source_file)
 (events,        │  (Delta)    │  immutable, replayable
  players)       └──────┬──────┘
                        │
                 ┌──────▼──────┐   • DQ rules → good vs quarantine (+ ratio gate)
                 │   SILVER    │   • dedup (ROW_NUMBER by event_id, latest ingest)
                 │  (Delta)    │   • dim_player SCD Type 2 via Delta MERGE
                 └──────┬──────┘
                        │
                 ┌──────▼──────┐   • fact_gameplay (point-in-time SCD2 join)
                 │    GOLD     │   • agg_daily_active (DAU + revenue by country)
                 │  (Delta)    │   • agg_player_ltv (lifetime value per player)
                 └─────────────┘
```

See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for a layer-by-layer deep dive
and design-decision rationale.

---

## Repo layout

```
├── conf/config.py                     # central config (local vs databricks)
├── src/
│   ├── generate_data.py               # synthetic raw events + player snapshots
│   ├── spark_utils.py                 # Spark session + Delta/Parquet helpers
│   ├── bronze.py                      # raw ingestion
│   ├── silver.py                      # DQ, quarantine, dedup, SCD2
│   ├── gold.py                        # star schema + aggregates
│   └── run_pipeline.py               # end-to-end runner
├── notebooks/
│   └── gaming_lakehouse_pipeline.py   # Databricks notebook (Delta MERGE, OPTIMIZE, SQL)
├── tests/test_pipeline.py             # pytest: DQ + SCD2 correctness
├── .github/workflows/ci.yml           # runs tests on push
└── requirements.txt
```

---

## Run it locally (no Databricks account needed)

Requires Python 3.9+ and Java 8/11/17 (for Spark).

```bash
pip install -r requirements.txt

# generate data + run bronze → silver → gold, writing Parquet under /tmp
LAKE_ROOT=/tmp/gaming_lakehouse python -m src.run_pipeline

# run the tests
pytest -q
```

Expected pipeline output (numbers vary slightly with the random seed):

```
[bronze] events ingested: 15000
[silver] events DQ: total=15000 bad=460 ratio=0.031
[silver] events_clean rows: 14540
[silver] dim_player (SCD2) versions: 1465
[gold] fact_gameplay rows: 14540
[gold] agg_daily_active rows: 21
[gold] agg_player_ltv rows: 500
```

---

## Run it on Databricks

1. Import `notebooks/gaming_lakehouse_pipeline.py` into your workspace
   (**Repos** → add this Git repo, or **Workspace → Import**).
2. Upload/generate raw data under `dbfs:/FileStore/gaming_lakehouse/raw`
   (run `src/generate_data.py` with `LAKEHOUSE_ENV=databricks`, or point `RAW`
   at your own source).
3. Attach to a cluster with Delta (any recent DBR) and **Run All**, or wire each
   `## section` as a task in a **Databricks Workflow** for orchestration.

The notebook uses **Auto Loader** (commented alternative), **Delta `MERGE`** for
SCD2, and `OPTIMIZE ... ZORDER` for performance.

---

## SCD Type 2 — the core pattern

`dim_player` keeps full history. When a player's tracked attributes
(`username`, `country`, `subscription_tier`) change, the current row is **expired**
and a **new current version** is inserted:

| player_id | subscription_tier | country | effective_from | effective_to | is_current |
|-----------|-------------------|---------|----------------|--------------|------------|
| P00000    | silver            | PH      | 2026-06-01     | 2026-06-01   | false      |
| P00000    | free              | US      | 2026-06-02     | 2026-06-02   | false      |
| P00000    | platinum          | US      | 2026-06-03     | 9999-12-31   | true       |

On Databricks this is a two-step **Delta `MERGE`** (expire, then insert). The
`gold.fact_gameplay` table then does a **point-in-time join** (`event_date BETWEEN
effective_from AND effective_to`) so each event is attributed to the player's tier
*as it was on that day* — the basis for historically-correct revenue attribution.

---

## Tech stack

PySpark · Spark SQL · Delta Lake · Databricks (Auto Loader, Workflows, `MERGE`,
`OPTIMIZE`/`ZORDER`) · Parquet · pytest · GitHub Actions

## License

MIT
