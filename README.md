# Agentic Uber Eats Marketplace Lakehouse Data Platform

A production-style lakehouse pipeline built on Databricks, processing a
synthetic Uber Eats-style marketplace dataset (orders, payments, merchants,
couriers, refunds, delivery SLA events, and support tickets) through a
governed medallion architecture with SCD Type 2 history tracking, native
data quality checks, and CI/CD-based deployment. A **real-time streaming
layer** (Kafka → landing zone → Auto Loader → watermarked dedup → SLA gold table) sits
alongside the batch pipeline.

## Architecture

```
raw_data/ (synthetic source files)
        │
        ▼
  Unity Catalog Volume (bronze.landing)
        │
        ▼  Auto Loader (incremental, schema-evolving ingestion)
  Bronze layer  →  raw_* Delta tables (append-only)
        │
        ▼  SCD Type 2 merge + native data quality checks
  Silver layer  →  dim_merchant, dim_courier, dim_customer (versioned)
                    orders_clean / orders_quarantine, etc.
        │
        ▼  As-of joins, liquid clustering, predictive optimization
  Gold layer    →  fact_orders, fact_payments, fact_refunds,
                    fact_delivery_sla, fact_support_tickets
```

### Streaming layer (order lifecycle events)

```
Python producer ─► Kafka (Docker, KRaft) ─► consumer ─► landing zone (JSON, dt=/hour= partitions;
                                                          Unity Catalog Volume today, S3 sink supported)
                                                              │
                         Auto Loader (Structured Streaming)  ◄┘
                                   ▼
                    bronze.raw_order_events        (raw: duplicates, late + bad events kept)
                                   ▼  watermark + dedup on event_id, row-level DQ
        silver.order_events  /  silver.order_events_quarantine
                                   ▼  per-order SLA, Delta MERGE, order-level DQ
   gold.fact_order_sla · gold.agg_sla_by_hour_city · gold.order_sla_dq_failures
```

## Results (from the notebook outputs)

Streaming layer, three incremental producer/consumer batches through Kafka (Docker):

| Metric | Value |
|---|---|
| Events ingested to bronze | 10,313 |
| Duplicates removed (~2.9%) | 302 |
| Quarantined (bad records) | 101 |
| Unreconciled events (bronze distinct = silver + quarantine + dropped) | 0 |
| Orders in `gold.fact_order_sla` (no duplicate `order_id`) | 2,054 |
| SLA met (45-minute target) / average delivery time | 84.9% / 36.1 min |
| dbt build (3 marts + views, 22 tests) | 27 / 27 passing |

SCD2 check: after a demo snapshot with 8 merchant, 5 courier and 6 customer changes, notebook 02 inserted and
closed exactly those versions (one current row per key, no gaps or overlaps); a re-run changed nothing.

Landing zone: the pipeline reads from a Unity Catalog Volume. The consumer also has an S3 sink and notebook 04
has an `s3` source mode, but the S3 path has not been exercised end to end yet.

## Tech stack

Databricks, Databricks Serverless Compute, Unity Catalog, Unity Catalog
Volumes, Delta Lake, Auto Loader, Medallion Architecture, PySpark, Spark SQL,
Structured Streaming (watermarks, stateful dedup, foreachBatch), Apache Kafka,
Docker, SCD Type 2 (window-function versioning), Delta MERGE
(incremental SLA fact), Star Schema Data Modeling, Liquid Clustering,
Predictive Optimization, Databricks Workflows, Databricks Asset Bundles,
GitHub Actions, pytest.

## What makes this a real SCD2 pipeline, not just a schema exercise

`dim_merchant` tracks full history of merchant status, rating, and location
changes over a 14-day simulated period. Every fact row in `fact_orders` is
joined against merchant history **as of the order's date** — not today's
current merchant status — via an as-of join on
`[effective_start_date, effective_end_date)`.

This means a merchant that got suspended on day 10 still correctly shows as
"Active" for orders placed on day 3. Validated in this build: **314 orders
(~$16.9K in revenue) were placed with merchants that were `Suspended` at the
time of the order** — a real signal that would be lost with a naive
"join to current dimension state" approach.

### How the SCD2 sync works (idempotent MERGE)

`src/scd2.py` is split in two so the risky part is small and the rest is unit-tested in CI:

* `build_versions` (pure PySpark, tested) collapses daily snapshots into one row per *version*. Change
  detection is null-safe (`NULL -> 'x'` is a change, `NULL -> NULL` is not) and duplicate snapshot rows are ignored.
* `sync_scd2_table` (Delta MERGE) matches on `(business key, effective_start_date)`: unseen versions are inserted
  and the previous current row is closed (`effective_end_date` set, `is_current = false`). Re-running with no
  new snapshots changes nothing.
* `scd2_health_check` asserts after every run: one current row per key, no gaps, no overlaps.

`data_generator/generate_extra_snapshot.py` creates a next-day snapshot with a few deliberate changes, so the
close-the-old-row behaviour can be demonstrated end to end.

## dbt analytics layer

`dbt/` builds tested marts on top of the gold tables (merchant SLA scorecard, daily city KPIs, merchant status at
order time) using `dbt-databricks` on a serverless SQL warehouse. 22 tests cover keys, accepted values, referential
integrity and SCD2/rate invariants; CI validates the project with `dbt parse`. See `dbt/README.md`.

## Orchestration (Airflow in Docker)

`orchestration/` defines the end-to-end run as one DAG, `uber_eats_daily_pipeline`:
Databricks batch job (bronze -> SCD2 silver -> gold) -> Databricks streaming job (Auto Loader -> silver events -> SLA gold)
-> `dbt build` (models + 22 tests). Databricks does the processing; Airflow schedules, orders, retries and fails the run
if a dbt test fails. CI validates the DAG on every push. See `orchestration/README.md`.

## Repository layout

```
data_generator/     synthetic batch data generation scripts
streaming/           Kafka docker-compose, order-event producer, consumer -> landing zone (S3 or local/Volume)
pipeline/            batch notebooks 01-03 + streaming notebooks 04-06
resources/           Databricks Asset Bundle job definitions (batch + streaming)
src/                 shared, testable PySpark modules (dq_utils, event_utils)
tests/               pytest unit tests (DQ, dedup, SLA, producer, consumer)
docs/                streaming runbook (AWS setup, run steps, troubleshooting)
.github/workflows/   CI/CD pipeline (test on every push, deploy on merge to main)
databricks.yml       Asset Bundle root config (dev/prod targets)
```

## Data quality

Native DQ checks are applied to orders and payments in the Silver layer.
Records failing any check (negative amounts, missing foreign keys, invalid
status values) are routed to `*_quarantine` tables instead of silently
breaking downstream Gold tables. The check logic itself lives in
`src/dq_utils.py` as plain, testable functions — covered by the project's pytest
suite (37 tests) that runs on every push via GitHub Actions.

## Streaming design decisions

* **At-least-once delivery, exactly-once results.** The consumer commits Kafka offsets only after a
  file is written to the landing zone, so a crash can re-deliver a batch (duplicates). Silver removes them by
  `event_id`, and its Delta writes carry `txnAppId`/`txnVersion` so retried micro-batches are not
  applied twice.
* **Bounded state with a watermark.** De-duplication keeps `event_id`s only for 15 minutes of event
  time. The producer's worst case (10 min late + 3 min duplicate delay) fits inside that budget, and a
  unit test fails if someone changes one without the other. Events later than the watermark are dropped
  by design; a reconciliation query (`bronze distinct ids = silver + quarantine + dropped`) makes any
  loss visible.
* **Bronze keeps everything.** Duplicates, late events and malformed records are preserved as received;
  cleaning is a silver concern, so bad data is always traceable.
* **Event-time, not arrival-order.** Gold computes stage durations from event timestamps, so
  out-of-order events still give the right SLA (covered by a test).
* **Incremental gold.** Only orders that received new events are recomputed and upserted with
  Delta `MERGE` on `order_id`.
* **Injected data problems.** The producer deliberately emits duplicates, late events and bad records
  (null order id, negative amount, unknown event type) so the quality layer has real work to do.

Run instructions: [`docs/streaming_runbook.md`](docs/streaming_runbook.md).

## CI/CD

Every push runs the full pytest suite against a local PySpark session (no
Databricks connection required for tests). On push to `main`, the pipeline
additionally deploys the Databricks Asset Bundle to the `dev` target,
updating the `uber_eats_lakehouse_pipeline` job definition in the workspace.

## Orchestration

The three notebooks run as a single Databricks Workflow
(`uber_eats_lakehouse_pipeline`) with task-level dependencies
(bronze → silver → gold), automatic retries, and a configurable `catalog`
parameter so the same job definition deploys cleanly to dev or prod.
A second job, `uber_eats_streaming_pipeline`, runs the streaming notebooks
(04 → 05 → 06) with `source` (`s3` / `volume`) and `s3_path` parameters.
