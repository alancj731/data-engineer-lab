CREATE TABLE IF NOT EXISTS raw.yellow_trips
(
    vendor_id             Int32,
    pickup_at             DateTime,
    dropoff_at            DateTime,
    passenger_count       Nullable(Int32),
    trip_distance         Float64,
    ratecode_id           Nullable(Int32),
    store_and_fwd_flag    LowCardinality(Nullable(String)),
    pu_location_id        Int32,
    do_location_id        Int32,
    payment_type          Int32,
    fare_amount           Float64,
    extra                 Float64,
    mta_tax               Float64,
    tip_amount            Float64,
    tolls_amount          Float64,
    improvement_surcharge Float64,
    total_amount          Float64,
    congestion_surcharge  Nullable(Float64),
    airport_fee           Nullable(Float64),
    trip_duration_min     Float64,
    source_month          LowCardinality(String),
    loaded_at             DateTime DEFAULT now()
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(pickup_at)
ORDER BY (pickup_at, pu_location_id)
