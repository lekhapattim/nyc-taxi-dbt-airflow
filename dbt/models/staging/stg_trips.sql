-- Staging: rename/cast, deduplicate, drop unusable rows.
-- TLC data has no trip id, so the dedupe key is a composite of the
-- fields that identify a trip.
--
-- Data-quality policy (decided 2026-12-13 after first dbt test run):
-- rows that fail a validity gate are excluded here and captured in
-- stg_trips_quarantine with their reject reasons, instead of being
-- silently dropped. First run on Oct 2026 (4,366,094 raw rows):
--   dropoff <= pickup : 53,807
--   fare_amount < 0   : 15,804
--   trip_distance <= 0: 150,591
-- (a row can fail more than one gate, so these overlap)
with source as (
    select * from {{ source('raw', 'raw_trips') }}
),

deduped as (
    select
        *,
        row_number() over (
            partition by vendor_id, pickup_at, dropoff_at,
                         pu_location_id, do_location_id, fare_amount
            order by source_month
        ) as rn
    from source
    where pickup_at is not null
      and dropoff_at is not null
      and dropoff_at > pickup_at
      and (fare_amount is null or fare_amount >= 0)
      and (trip_distance is null or trip_distance > 0)
)

select
    md5(
        coalesce(vendor_id::text, '') || '|' ||
        pickup_at::text || '|' ||
        dropoff_at::text || '|' ||
        coalesce(pu_location_id::text, '') || '|' ||
        coalesce(do_location_id::text, '') || '|' ||
        coalesce(fare_amount::text, '')
    ) as trip_key,
    vendor_id,
    pickup_at,
    dropoff_at,
    passenger_count,
    trip_distance,
    rate_code_id,
    store_and_fwd_flag,
    pu_location_id,
    do_location_id,
    payment_type,
    fare_amount,
    extra,
    mta_tax,
    tip_amount,
    tolls_amount,
    improvement_surcharge,
    total_amount,
    congestion_surcharge,
    airport_fee,
    cbd_congestion_fee,
    source_month
from deduped
where rn = 1
