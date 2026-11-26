{{ config(order_by='(pickup_weekday, pickup_hour)') }}

-- Average trips per hour for each weekday: great for a heatmap visual.
select
    pickup_weekday,
    pickup_hour,
    count() / uniqExact(pickup_date)          as avg_trips_per_hour,
    round(avg(total_amount), 2)               as avg_fare
from {{ ref('stg_yellow_trips') }}
group by pickup_weekday, pickup_hour
