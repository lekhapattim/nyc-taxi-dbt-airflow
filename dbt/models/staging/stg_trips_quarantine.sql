-- Quarantine: every raw row staging rejects for a validity reason,
-- kept with its reject reasons so nothing disappears silently.
-- Together stg_trips + stg_trips_quarantine account for the raw
-- load (minus exact duplicates and null-timestamp rows).
select
    *,
    concat_ws(
        '; ',
        case when dropoff_at <= pickup_at
             then 'dropoff_not_after_pickup' end,
        case when fare_amount < 0
             then 'negative_fare' end,
        case when trip_distance <= 0
             then 'non_positive_distance' end
    ) as reject_reasons
from {{ source('raw', 'raw_trips') }}
where pickup_at is not null
  and dropoff_at is not null
  and (
       dropoff_at <= pickup_at
    or fare_amount < 0
    or trip_distance <= 0
  )
