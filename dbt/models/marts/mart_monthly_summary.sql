select
    pickup_month,
    count(*) as trips,
    sum(total_amount) as revenue,
    avg(fare_amount) as avg_fare,
    avg(trip_distance) as avg_trip_distance,
    avg(case when payment_type_name = 'Credit card' then 1.0 else 0.0 end)
        as pct_credit_card
from {{ ref('int_trips') }}
group by pickup_month
