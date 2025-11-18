{{
    config(
        materialized='view',
        tags=['intermediate', 'metrics', 'snowflake']
    )
}}

with telemetry as (
    select * from {{ ref('stg_vehicle_telemetry') }}
),

-- Get the last known location for each vehicle
last_location as (
    select
        vin,
        latitude as last_latitude,
        longitude as last_longitude,
        row_number() over (partition by vin order by telemetry_timestamp desc) as rn
    from telemetry
),

last_location_filtered as (
    select
        vin,
        last_latitude,
        last_longitude
    from last_location
    where rn = 1
),

-- Aggregate vehicle metrics
vehicle_metrics as (
    select
        vin,
        count(*) as reading_count,
        min(telemetry_timestamp) as first_reading_ts,
        max(telemetry_timestamp) as last_reading_ts,

        -- Engine metrics
        avg(engine_temp_celsius) as avg_engine_temp,
        max(engine_temp_celsius) as max_engine_temp,

        -- Performance metrics
        avg(rpm) as avg_rpm,
        max(rpm) as max_rpm,

        -- Fuel metrics
        avg(fuel_level_pct) as avg_fuel_level,
        min(fuel_level_pct) as min_fuel_level,

        -- Battery metrics
        avg(battery_voltage) as avg_battery_voltage,
        min(battery_voltage) as min_battery_voltage,

        -- Mileage
        max(mileage_km) as total_mileage,
        max(mileage_km) - min(mileage_km) as mileage_delta,

        -- Average location
        avg(latitude) as avg_latitude,
        avg(longitude) as avg_longitude

    from telemetry
    group by vin
)

-- Join metrics with last location
select
    vm.*,
    ll.last_latitude,
    ll.last_longitude
from vehicle_metrics vm
left join last_location_filtered ll on vm.vin = ll.vin
