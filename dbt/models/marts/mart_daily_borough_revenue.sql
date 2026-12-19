select
    pickup_date,
    pickup_borough,
    count(*) as trips,
    sum(total_amount) as revenue,
    avg(fare_amount) as avg_fare,
    avg(trip_distance) as avg_trip_distance,
    avg(tip_amount) as avg_tip
from {{ ref('int_trips') }}
group by pickup_date, pickup_borough
