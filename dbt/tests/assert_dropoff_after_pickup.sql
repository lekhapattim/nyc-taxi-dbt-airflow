-- Custom gate: dropoff must be after pickup.
select trip_key, pickup_at, dropoff_at
from {{ ref('stg_trips') }}
where dropoff_at <= pickup_at
