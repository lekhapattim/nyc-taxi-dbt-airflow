-- Intermediate: derived fields + borough lookup.
-- Payment type codes per TLC data dictionary.
select
    t.*,
    z.borough as pickup_borough,
    z.zone as pickup_zone,
    extract(epoch from (t.dropoff_at - t.pickup_at)) / 60.0
        as trip_duration_minutes,
    case
        when t.trip_distance > 0 then t.fare_amount / t.trip_distance
    end as fare_per_mile,
    case
        when extract(epoch from (t.dropoff_at - t.pickup_at)) > 0
        then t.trip_distance
             / (extract(epoch from (t.dropoff_at - t.pickup_at)) / 3600.0)
    end as speed_mph,
    case t.payment_type
        when 0 then 'Flex Fare'
        when 1 then 'Credit card'
        when 2 then 'Cash'
        when 3 then 'No charge'
        when 4 then 'Dispute'
        when 5 then 'Unknown'
        when 6 then 'Voided trip'
        else 'Other'
    end as payment_type_name,
    date_trunc('day', t.pickup_at)::date as pickup_date,
    date_trunc('month', t.pickup_at)::date as pickup_month
from {{ ref('stg_trips') }} t
left join {{ ref('stg_taxi_zones') }} z
    on t.pu_location_id = z.location_id
