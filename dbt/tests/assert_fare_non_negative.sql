-- Custom gate: fares should never be negative past staging.
-- Returns failing rows; dbt test passes when this returns none.
select trip_key, fare_amount
from {{ ref('stg_trips') }}
where fare_amount < 0
