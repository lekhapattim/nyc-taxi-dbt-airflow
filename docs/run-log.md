# Run log

Dated evidence that the pipeline runs end-to-end with green tests.

## 2026-12-13 — October 2026, first end-to-end run

Environment: Windows, Docker Desktop (WSL 2), PostgreSQL + Airflow
via Docker Compose; loader and dbt run in the scheduler container.

- Loaded October 2026 Yellow Taxi data: **4,366,094 rows** in
  `raw.raw_trips`; `raw.load_log` matches the source count exactly.
- First `dbt run`: PASS=5 (staging/intermediate views, both marts).
  First `dbt test`: 13/16 — failures were negative fares (15,804
  staged rows), zero/negative distance (150,591), and dropoff not
  after pickup (53,807); 217,179 staged rows (5.1%) failed at least
  one gate. Coverage passed.
- Added `stg_trips_quarantine`: staging excludes invalid rows and
  records every rejected row with its reject reasons.
  Re-run: **`dbt run` PASS=6, `dbt test` PASS=16**, no warnings.
  `mart_daily_borough_revenue`: 257 rows.
- Quarantine breakdown (220,453 raw rows, counted before
  deduplication): non_positive_distance 150,841;
  dropoff_not_after_pickup 52,450; negative_fare 14,138;
  negative_fare + non_positive_distance 1,666;
  dropoff_not_after_pickup + non_positive_distance 1,358.
- Triggered the `nyc_taxi_pipeline` DAG for 2026-10: all four tasks
  green (extract/load -> dbt run -> dbt test -> dbt docs).
- Idempotency check after the DAG re-load: `raw.raw_trips` still
  exactly **4,366,094** rows — re-running a month replaces it, never
  duplicates it.

## 2026-12-13 (evening) — September 2026 backfill

- First two September attempts failed in extract/load with
  "Repetition level histogram size mismatch". Root cause: the
  September file adds a `request_source` column typed as Parquet
  `large_string`, which pyarrow 19.0.0 in the Airflow container
  cannot read. The download itself was complete — pyarrow 21 reads
  the same file fine.
- Fixes applied: pyarrow pinned to 21.x in the Airflow image;
  downloads made atomic (`.part` file, validate, rename) with
  cache validation so a retry re-downloads instead of re-reading a
  bad cache entry; `max_active_runs=1` so overlapping runs cannot
  share the cache; shared webserver/scheduler secret key so the UI
  can serve task logs.
- Re-triggered September run succeeded (8:07–8:14 PM CT):
  **3,876,044 rows** loaded. `raw.load_log` now shows both months —
  September 3,876,044 + October 4,366,094 = **8,242,138 rows** —
  and `mart_monthly_summary` shows both months (plus a few stray
  pickup months from other years present in the source timestamps,
  e.g. 2009-01, left visible).
