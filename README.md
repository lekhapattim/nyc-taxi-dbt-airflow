# NYC Taxi dbt + Airflow Pipeline

A daily data pipeline on public NYC TLC Yellow Taxi trip data:
Airflow extracts and loads raw trips into PostgreSQL, dbt models them
from staging through to revenue marts, and dbt validation gates fail
the run before bad data reaches the marts.

Nothing here touches employer data — the dataset is public Parquet
from the NYC Taxi & Limousine Commission.

## Architecture

```mermaid
flowchart LR
    TLC["NYC TLC Yellow Taxi<br/>Parquet (public)"] --> LOAD["Airflow extract / load<br/>scripts/extract_load.py"]
    ZONES["Taxi zone lookup"] --> LOAD
    LOAD --> RAW[("PostgreSQL raw<br/>raw_trips · taxi_zones · load_log")]
    RAW --> STG["dbt staging<br/>stg_trips · stg_taxi_zones"]
    RAW --> QUAR["stg_trips_quarantine<br/>rejected rows + reasons"]
    STG --> INT["dbt intermediate<br/>int_trips"]
    INT --> MARTS["dbt marts<br/>mart_daily_borough_revenue<br/>mart_monthly_summary"]
    MARTS --> TESTS{{"dbt validation gates<br/>16 tests, incl. coverage<br/>vs raw source count"}}
```

### In words

1. **Extract / load** (`scripts/extract_load.py`, run by Airflow):
   downloads one month of Yellow Taxi Parquet, loads it into
   `raw.raw_trips`, loads the taxi-zone lookup into `raw.taxi_zones`,
   and records the source row count in `raw.load_log`. Re-running a
   month replaces that month's rows — loads are idempotent.
2. **dbt staging** (`stg_trips`, `stg_taxi_zones`,
   `stg_trips_quarantine`): rename/cast columns, deduplicate, and
   split invalid rows into a quarantine model with their reject
   reasons instead of silently dropping them (see below).
3. **dbt intermediate** (`int_trips`): trip duration, fare per mile,
   speed, payment-type names, pickup borough.
4. **dbt marts**: `mart_daily_borough_revenue` (trips, revenue, avg
   fare by borough and day) and `mart_monthly_summary`.
5. **Validation gates** (dbt tests): not_null/unique, accepted
   payment types, and custom checks — fare >= 0, distance > 0,
   dropoff after pickup, and a coverage check comparing mart trip
   counts against the raw source count.
6. **Airflow DAG** (`dags/nyc_taxi_pipeline.py`): daily schedule,
   extract/load (with retries) -> dbt run -> dbt test -> dbt docs.

## How to run it

Prereqs: Docker + Docker Compose.

```bash
cp dbt/profiles.yml.example dbt/profiles.yml
docker compose up -d          # Postgres + Airflow (first boot is slow:
                              # dbt/pyarrow install into the Airflow image)
# Airflow UI: http://localhost:8080  (admin / admin)
# Postgres:   localhost:5432, db "taxi", user/pass "taxi" (local dev only)
```

Trigger the pipeline for a specific month (backfill) from the CLI:

```bash
docker compose exec airflow-scheduler airflow dags trigger \
  nyc_taxi_pipeline --conf '{"month": "2026-09"}'
docker compose exec airflow-scheduler airflow dags list-runs \
  -d nyc_taxi_pipeline
```

## Data quality: quarantine, don't silently drop

The first `dbt test` run on October 2026 passed 13 of 16 tests. The
three failures were real messiness in the source data, and looking at
the failing rows showed distinct causes:

- **Negative fares** (15,804 staged rows): real distances and
  durations, but fare *and* total negative, mostly payment types
  "no charge" and "dispute" — reversals/voids, not revenue.
- **Zero/negative distance** (150,591 staged rows): seconds-long
  records with flat fares ($3 minimums, $50/$85 flat rates) — the
  meter never really engaged. They would poison fare-per-mile and
  speed calculations.
- **Dropoff not after pickup** (53,807 staged rows): clock/meter
  glitches.

217,179 staged rows (5.1%) failed at least one gate. Rather than
filtering them away silently, staging excludes invalid rows from
`stg_trips` and writes every rejected row to `stg_trips_quarantine`
with its reject reasons, so what was excluded — and why — stays
auditable. After that change: `dbt run` PASS=6, `dbt test` PASS=16,
including the coverage gate against the raw source count.

October 2026 quarantine breakdown (220,453 raw rows; slightly higher
than the staged count because quarantine counts rows before
deduplication):

| Reject reasons | Rows |
| --- | ---: |
| non_positive_distance | 150,841 |
| dropoff_not_after_pickup | 52,450 |
| negative_fare | 14,138 |
| negative_fare; non_positive_distance | 1,666 |
| dropoff_not_after_pickup; non_positive_distance | 1,358 |

## Build log

- [x] Docker Compose up (Postgres + Airflow, Windows/WSL 2);
      October 2026 loaded — 4,366,094 rows, `load_log` matches the
      source count.
- [x] dbt staging/intermediate/marts built; validation gates caught
      the three data-quality issues above.
- [x] Quarantine model added; `dbt run` PASS=6, `dbt test` PASS=16.
- [x] Airflow DAG end-to-end: extract/load -> dbt run -> dbt test ->
      dbt docs, all four tasks green.
- [x] Idempotency verified: re-loading October 2026 through the DAG
      left `raw.raw_trips` at exactly 4,366,094 rows.
- [x] September 2026 backfill: loaded 3,876,044 rows alongside
      October's 4,366,094 (8,242,138 total); `load_log` and
      `mart_monthly_summary` show both months.
- [x] Hardened after the September load exposed two real failure
      modes (see below): atomic, validated downloads so a retry can
      actually fix a bad cache entry, `max_active_runs=1`, and
      pyarrow pinned to 21.x in the Airflow image.

See `docs/run-log.md` for the dated run evidence.

## Two failure modes worth knowing about

**Retries don't help when the failure is cached.** The loader
originally downloaded straight into its cache path and trusted any
file that existed, so if a download was ever partial, every Airflow
retry re-read the same bad Parquet. Downloads are now atomic (write
to a `.part` file, validate, then rename), and a cached file that
fails validation is discarded and re-downloaded — which is what
makes a retry meaningful.

**Schema drift breaks old readers.** September 2026's file added a
`request_source` column typed as Parquet `large_string`, which the
container's pyarrow 19.0.0 could not read ("Repetition level
histogram size mismatch"). The download was never corrupt — the
reader was too old. pyarrow is pinned to 21.x, which reads both
months. The monthly mart also surfaces a handful of stray pickup
timestamps from other years (2009, etc.) present in the source
data — left visible rather than silently filtered.

## Continuous integration

Every push and pull request runs GitHub Actions
(`.github/workflows/ci.yml`): a throwaway PostgreSQL 16 service, a
small synthetic raw layer (`ci/seed_raw.sql` — 50 valid trips plus
one row per quarantine reason, so CI never downloads a month of TLC
data), a syntax check of the DAG and loader, then `dbt run` and
`dbt test` against the seeded data. A green check therefore means
the models build, the quarantine split works, and all 16 validation
gates pass — verifiable from the repo homepage, no local setup
needed. The same steps were run locally against a throwaway
Postgres before publishing: `dbt run` PASS=6, `dbt test` PASS=16,
50 staged, 3 quarantined with all three reject reasons.

## Data source

NYC TLC trip record data (public):
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
