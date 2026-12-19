-- Custom gate: trip distance must be positive.
select trip_key, trip_distance
from {{ ref('stg_trips') }}
where trip_distance <= 0
