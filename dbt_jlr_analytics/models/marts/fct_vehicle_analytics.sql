{{
    config(
        materialized='table',
        tags=['marts', 'analytics', 'snowflake']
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

-- Aggregate vehicle analytics
vehicle_analytics as (
    select
        vin,

        -- Engine health
        avg(engine_temp_celsius) as avg_engine_temp,
        max(engine_temp_celsius) as max_engine_temp,
        min(engine_temp_celsius) as min_engine_temp,

        -- Mileage tracking
        max(mileage_km) as total_mileage,
        min(mileage_km) as starting_mileage,
        max(mileage_km) - min(mileage_km) as total_distance_traveled,

        -- Fuel metrics
        avg(fuel_level_pct) as avg_fuel_level,
        min(fuel_level_pct) as min_fuel_level,
        max(fuel_level_pct) as max_fuel_level,

        -- Battery health (for EVs)
        avg(battery_voltage) as avg_battery_voltage,
        min(battery_voltage) as min_battery_voltage,
        max(battery_voltage) as max_battery_voltage,

        -- Performance
        avg(rpm) as avg_rpm,
        max(rpm) as max_rpm,

        -- Data freshness
        max(telemetry_timestamp) as last_reading_timestamp,
        count(*) as total_readings,

        current_timestamp() as updated_at

    from telemetry
    group by vin
)

-- Join analytics with last location
select
    va.*,
    ll.last_latitude,
    ll.last_longitude
from vehicle_analytics va
left join last_location_filtered ll on va.vin = ll.vin
