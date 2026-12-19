-- Synthetic raw layer for CI (.github/workflows/ci.yml).
--
-- Mirrors the tables scripts/extract_load.py creates, but with 53
-- hand-shaped rows instead of a month of TLC data: 50 valid trips
-- plus one row per quarantine reason (negative fare, non-positive
-- distance, dropoff not after pickup). That keeps CI fast and
-- deterministic while still exercising staging, the quarantine
-- split, the intermediate derivations, both marts, and every dbt
-- test -- including the coverage gate (50 staged / 53 source rows
-- is above its 90% threshold).

CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE raw.raw_trips (
    vendor_id int,
    pickup_at timestamp,
    dropoff_at timestamp,
    passenger_count double precision,
    trip_distance double precision,
    rate_code_id double precision,
    store_and_fwd_flag text,
    pu_location_id int,
    do_location_id int,
    payment_type int,
    fare_amount double precision,
    extra double precision,
    mta_tax double precision,
    tip_amount double precision,
    tolls_amount double precision,
    improvement_surcharge double precision,
    total_amount double precision,
    congestion_surcharge double precision,
    airport_fee double precision,
    cbd_congestion_fee double precision,
    source_month text
);

CREATE TABLE raw.taxi_zones (
    location_id int,
    borough text,
    zone text,
    service_zone text
);

CREATE TABLE raw.load_log (
    source_month text PRIMARY KEY,
    source_rows bigint,
    loaded_at timestamptz DEFAULT now()
);

INSERT INTO raw.taxi_zones VALUES
    (1, 'Manhattan', 'Midtown Center', 'Yellow Zone'),
    (2, 'Brooklyn', 'Williamsburg (North Side)', 'Boro Zone'),
    (3, 'Queens', 'Astoria', 'Boro Zone');

-- 50 valid trips across two pickup boroughs and both main payment types.
INSERT INTO raw.raw_trips
SELECT
    1,
    timestamp '2026-10-01 08:00:00' + (i || ' minutes')::interval,
    timestamp '2026-10-01 08:15:00' + (i || ' minutes')::interval,
    1,
    2.0 + i * 0.1,
    1,
    'N',
    CASE WHEN i % 2 = 0 THEN 1 ELSE 2 END,
    3,
    CASE WHEN i % 3 = 0 THEN 2 ELSE 1 END,
    10.0 + i * 0.25,
    0.5,
    0.5,
    2.0,
    0,
    1.0,
    14.0 + i * 0.25,
    2.5,
    0,
    0.75,
    '2026-10'
FROM generate_series(1, 50) AS i;

-- One row per quarantine reason; staging must exclude all three and
-- stg_trips_quarantine must capture them with their reject reasons.
INSERT INTO raw.raw_trips
    (vendor_id, pickup_at, dropoff_at, passenger_count, trip_distance,
     pu_location_id, do_location_id, payment_type, fare_amount,
     total_amount, source_month)
VALUES
    (1, '2026-10-02 09:00:00', '2026-10-02 09:20:00', 1, 3.0,
     1, 2, 3, -12.0, -12.0, '2026-10'),          -- negative fare
    (1, '2026-10-02 10:00:00', '2026-10-02 10:01:00', 1, 0,
     1, 2, 1, 3.0, 3.0, '2026-10'),              -- non-positive distance
    (1, '2026-10-02 11:00:00', '2026-10-02 10:50:00', 1, 1.5,
     1, 2, 1, 8.0, 8.0, '2026-10');              -- dropoff before pickup

INSERT INTO raw.load_log (source_month, source_rows)
VALUES ('2026-10', 53);
