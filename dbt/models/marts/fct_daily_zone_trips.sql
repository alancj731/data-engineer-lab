{{ config(order_by='(pickup_date, pu_location_id)') }}

-- One row per day per pickup zone: the main table for Power BI.
select
    t.pickup_date,
    t.pu_location_id,
    z.borough                                  as pickup_borough,
    z.zone                                     as pickup_zone,
    count()                                    as trips,
    sum(t.passenger_count)                     as passengers,
    round(sum(t.total_amount), 2)              as revenue,
    round(avg(t.trip_distance), 2)             as avg_distance_miles,
    round(avg(t.trip_duration_min), 1)         as avg_duration_min,
    round(sumIf(t.tip_amount, t.payment_method = 'Credit card')
          / nullIf(sumIf(t.fare_amount, t.payment_method = 'Credit card'), 0) * 100, 1)
                                               as card_tip_pct
from {{ ref('stg_yellow_trips') }} t
left join {{ ref('dim_zones') }} z on t.pu_location_id = z.location_id
group by t.pickup_date, t.pu_location_id, z.borough, z.zone
