select
    cityHash64(vendor_id, pickup_at, dropoff_at, pu_location_id, do_location_id, total_amount) as trip_id,
    vendor_id,
    pickup_at,
    dropoff_at,
    toDate(pickup_at)                     as pickup_date,
    toHour(pickup_at)                     as pickup_hour,
    toDayOfWeek(pickup_at)                as pickup_weekday,   -- 1 = Monday
    passenger_count,
    trip_distance,
    trip_duration_min,
    pu_location_id,
    do_location_id,
    case payment_type
        when 1 then 'Credit card'
        when 2 then 'Cash'
        when 3 then 'No charge'
        when 4 then 'Dispute'
        else 'Other'
    end                                   as payment_method,
    fare_amount,
    tip_amount,
    tolls_amount,
    total_amount,
    source_month
from {{ source('raw', 'yellow_trips') }}
