"""Extract one month of NYC TLC Yellow Taxi data and load it raw to Postgres.

- Downloads yellow_tripdata_YYYY-MM.parquet (public, no key needed)
- Loads it into raw.raw_trips, tagged with source_month
- Loads the taxi-zone lookup into raw.taxi_zones
- Records the source row count in raw.load_log (the coverage gate
  in dbt compares mart counts against this number)
- Idempotent: re-running a month deletes and reloads that month only

Usage:
    python scripts/extract_load.py --month 2026-10
Connection comes from env vars PGHOST/PGPORT/PGUSER/PGPASSWORD/PGDATABASE,
defaulting to the docker-compose Postgres on localhost.
"""
import argparse
import csv
import io
import os
import sys
import urllib.request

import psycopg2
import pyarrow.parquet as pq

TRIP_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
ZONE_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

# Columns we keep from the Parquet file. The TLC schema drifts over the
# years (e.g. cbd_congestion_fee appeared in 2025), so the loader aligns
# whatever the file has to this list and NULL-fills anything missing.
RAW_COLUMNS = [
    ("vendor_id", "VendorID", "int"),
    ("pickup_at", "tpep_pickup_datetime", "timestamp"),
    ("dropoff_at", "tpep_dropoff_datetime", "timestamp"),
    ("passenger_count", "passenger_count", "double precision"),
    ("trip_distance", "trip_distance", "double precision"),
    ("rate_code_id", "RatecodeID", "double precision"),
    ("store_and_fwd_flag", "store_and_fwd_flag", "text"),
    ("pu_location_id", "PULocationID", "int"),
    ("do_location_id", "DOLocationID", "int"),
    ("payment_type", "payment_type", "int"),
    ("fare_amount", "fare_amount", "double precision"),
    ("extra", "extra", "double precision"),
    ("mta_tax", "mta_tax", "double precision"),
    ("tip_amount", "tip_amount", "double precision"),
    ("tolls_amount", "tolls_amount", "double precision"),
    ("improvement_surcharge", "improvement_surcharge", "double precision"),
    ("total_amount", "total_amount", "double precision"),
    ("congestion_surcharge", "congestion_surcharge", "double precision"),
    ("airport_fee", "Airport_fee", "double precision"),
    ("cbd_congestion_fee", "cbd_congestion_fee", "double precision"),
]


def connect():
    return psycopg2.connect(
        host=os.environ.get("PGHOST", "localhost"),
        port=os.environ.get("PGPORT", "5432"),
        user=os.environ.get("PGUSER", "taxi"),
        password=os.environ.get("PGPASSWORD", "taxi"),
        dbname=os.environ.get("PGDATABASE", "taxi"),
    )


def ensure_schema(cur):
    cur.execute("CREATE SCHEMA IF NOT EXISTS raw")
    cols = ", ".join(f"{name} {typ}" for name, _, typ in RAW_COLUMNS)
    cur.execute(
        f"CREATE TABLE IF NOT EXISTS raw.raw_trips ({cols}, source_month text)"
    )
    cur.execute(
        """CREATE TABLE IF NOT EXISTS raw.taxi_zones (
               location_id int, borough text, zone text, service_zone text)"""
    )
    cur.execute(
        """CREATE TABLE IF NOT EXISTS raw.load_log (
               source_month text PRIMARY KEY,
               source_rows bigint,
               loaded_at timestamptz DEFAULT now())"""
    )


def download(url, dest, validate=None):
    """Download atomically: write to a unique .part file, validate it,
    then rename into place. A partial/corrupt download therefore never
    becomes the cached file that later runs (and Airflow retries) reuse.
    """
    print(f"downloading {url}")
    part = f"{dest}.part-{os.getpid()}"
    try:
        urllib.request.urlretrieve(url, part)
        if validate is not None:
            validate(part)
        os.replace(part, dest)
    except BaseException:
        if os.path.exists(part):
            os.remove(part)
        raise
    print(f"saved {dest} ({os.path.getsize(dest) / 1e6:.1f} MB)")


def validate_parquet(path):
    """Raise if the file is not a readable Parquet file with rows."""
    metadata = pq.ParquetFile(path).metadata
    if metadata is None or metadata.num_rows == 0:
        raise ValueError(f"{path} has no rows")


def validate_zone_csv(path):
    with open(path, newline="") as f:
        header = f.readline()
    if "LocationID" not in header:
        raise ValueError(f"{path} is missing the LocationID header")


def ensure_cached(url, dest, validate):
    """Use the cached file only if it validates; otherwise replace it.

    This is what makes an Airflow retry useful after a bad download:
    instead of re-reading the same corrupt cache entry three times,
    the retry detects it, discards it, and downloads a fresh copy.
    """
    if os.path.exists(dest):
        try:
            validate(dest)
            return
        except Exception as exc:
            print(f"cached {dest} is invalid ({exc}); re-downloading")
            os.remove(dest)
    download(url, dest, validate=validate)


def load_trips(cur, month, parquet_path):
    table = pq.read_table(parquet_path)
    source_rows = table.num_rows
    print(f"source rows: {source_rows:,}")
    present = set(table.column_names)

    # Idempotency: replace this month, leave other months alone.
    cur.execute("DELETE FROM raw.raw_trips WHERE source_month = %s", (month,))

    # Stream through CSV + COPY — much faster than row-by-row inserts
    # at ~3-4M rows/month.
    buf = io.StringIO()
    writer = csv.writer(buf)
    columns = {
        src: table.column(src).to_pylist() if src in present else None
        for _, src, _ in RAW_COLUMNS
    }
    for i in range(source_rows):
        row = []
        for _, src, _ in RAW_COLUMNS:
            values = columns[src]
            row.append("" if values is None or values[i] is None else values[i])
        row.append(month)
        writer.writerow(row)
    buf.seek(0)
    col_names = ", ".join(name for name, _, _ in RAW_COLUMNS) + ", source_month"
    cur.copy_expert(
        f"COPY raw.raw_trips ({col_names}) FROM STDIN WITH CSV NULL ''", buf
    )
    cur.execute(
        """INSERT INTO raw.load_log (source_month, source_rows)
           VALUES (%s, %s)
           ON CONFLICT (source_month)
           DO UPDATE SET source_rows = EXCLUDED.source_rows, loaded_at = now()""",
        (month, source_rows),
    )
    return source_rows


def load_zones(cur, csv_path):
    cur.execute("TRUNCATE raw.taxi_zones")
    with open(csv_path, newline="") as f:
        reader = csv.DictReader(f)
        rows = [
            (r["LocationID"], r["Borough"], r["Zone"], r["service_zone"])
            for r in reader
        ]
    cur.executemany("INSERT INTO raw.taxi_zones VALUES (%s, %s, %s, %s)", rows)
    print(f"zones loaded: {len(rows)}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True, help="YYYY-MM, e.g. 2026-10")
    parser.add_argument("--data-dir", default="data")
    args = parser.parse_args()

    os.makedirs(args.data_dir, exist_ok=True)
    parquet_path = os.path.join(args.data_dir, f"yellow_tripdata_{args.month}.parquet")
    zone_path = os.path.join(args.data_dir, "taxi_zone_lookup.csv")
    ensure_cached(
        TRIP_URL.format(month=args.month), parquet_path, validate_parquet
    )
    ensure_cached(ZONE_URL, zone_path, validate_zone_csv)

    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            ensure_schema(cur)
            load_zones(cur, zone_path)
            load_trips(cur, args.month, parquet_path)
    finally:
        conn.close()
    print("done")


if __name__ == "__main__":
    sys.exit(main())
