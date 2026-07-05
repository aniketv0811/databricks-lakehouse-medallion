# Architecture & Design Decisions

This document explains *why* each layer is built the way it is — the reasoning an
interviewer probes for.

## Medallion layers and their contracts

### Bronze — faithful raw capture
- **Contract:** never lose or alter source data. Add only provenance
  (`_ingest_ts`, `_source_file`).
- **No** filtering, dedup, or typing here. If silver logic has a bug, we can
  always reprocess from bronze without re-pulling from the source.
- On Databricks this is **Auto Loader** (`cloudFiles`): incremental, exactly-once
  file discovery with a tracked schema location. Locally it's a batch JSON read
  so the project runs anywhere.

### Silver — cleansed, conformed, historized
Three responsibilities:

1. **Data quality + quarantine.** Each record is checked (non-null keys, valid
   enums, non-negative amounts, parseable timestamps). Good rows proceed; bad
   rows are written to a **quarantine** path with a `_dq_reason` so they can be
   triaged, *not* silently dropped. A **bad-record ratio gate** fails the run if
   corruption exceeds a threshold (default 5%) — in production this is where an
   **SNS/Slack alert** fires.
2. **Deduplication.** Sources are at-least-once, so events can arrive twice. We
   keep exactly one row per `event_id`, the latest by `_ingest_ts`, using
   `ROW_NUMBER()` over a window.
3. **SCD Type 2 dimension.** `dim_player` tracks attribute history (see below).

### Gold — business-ready star schema
- `fact_gameplay`: one row per clean event, joined to the correct historical
  player version (**point-in-time join** on the SCD2 date range).
- `agg_daily_active`: DAU, revenue, event counts per day per country.
- `agg_player_ltv`: lifetime revenue, purchase count, first/last seen per player.
- Partitioned by `event_date`; `OPTIMIZE ... ZORDER BY (player_id)` for selective
  query speed.

## SCD Type 2 implementation

Two implementations are provided intentionally:

- **`build_scd2_players_merge`** — production path using Delta `MERGE`. Two steps:
  1. **Expire**: `MERGE` on `player_id AND is_current = true` for changed players,
     setting `is_current = false` and `effective_to = snapshot_date - 1`.
  2. **Insert**: append the new current version with `effective_to = 9999-12-31`.
  Change detection uses a **SHA-256 hash** of the tracked columns compared to the
  current version's hash — cheap and robust.

- **`build_scd2_players_portable`** — pure-Spark rebuild from all snapshots using
  `lag()`/`lead()` windows. Used in tests and to explain the mechanics without a
  Delta dependency.

**Invariants enforced by tests:**
- No overlapping intervals per player (`effective_to < next effective_from`).
- Exactly one `is_current = true` row per player.

## Why storage-agnostic (Delta vs Parquet)

The transformation, DQ, dedup, and SCD2 logic are identical regardless of format.
A single config flag (`USE_DELTA`) switches the writer. This keeps notebooks
portable between local development / CI (Parquet, no Databricks needed) and the
Databricks workspace (Delta) — the same pattern real teams use to test pipeline
logic cheaply before it hits a cluster.

## Performance choices

- **Partitioning** by `event_date` enables partition pruning for date-filtered
  queries (the common analytics access pattern).
- **`OPTIMIZE`** compacts the many small files that streaming/among-partition
  writes create (the "small files problem").
- **`ZORDER BY (player_id)`** co-locates data by a high-cardinality filter/join
  key, cutting the data scanned for player-level lookups.
- **`spark.sql.shuffle.partitions`** is small (8) for local runs; in production
  it's tuned to cluster size and data volume.

## What I'd add for a real production deployment

- **Unity Catalog** for governance, lineage, and three-level namespacing
  (`catalog.schema.table`) instead of raw paths.
- **Delta Live Tables / Lakeflow Declarative Pipelines** to express the medallion
  flow declaratively with built-in expectations.
- **Databricks Workflows** with task dependencies, retries, and alerting.
- **Expectations-based DQ** (e.g. Great Expectations or DLT `EXPECT`) with metrics
  published to a dashboard.
- **CDC ingestion** from the operational store (e.g. Debezium → Kafka → Auto
  Loader) rather than daily snapshots for the dimension.
