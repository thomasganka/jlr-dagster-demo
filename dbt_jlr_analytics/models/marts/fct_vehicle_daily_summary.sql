{{
    config(
        materialized='table',
        tags=['marts', 'daily', 'snowflake']
    )
}}

with telemetry as (
    select * from {{ ref('stg_vehicle_telemetry') }}
),

daily_summary as (
    select
        vin,
        to_date(telemetry_timestamp) as summary_date,

        count(*) as reading_count,

        -- Engine health indicators
        avg(engine_temp_celsius) as avg_engine_temp,
        max(engine_temp_celsius) as max_engine_temp,
        stddev(engine_temp_celsius) as stddev_engine_temp,

        -- Performance indicators
        avg(rpm) as avg_rpm,
        max(rpm) as max_rpm,

        -- Fuel efficiency
        avg(fuel_level_pct) as avg_fuel_level,
        max(fuel_level_pct) - min(fuel_level_pct) as fuel_consumed_pct,

        -- Battery health (for EVs)
        avg(battery_voltage) as avg_battery_voltage,
        min(battery_voltage) as min_battery_voltage,

        -- Mileage tracking
        max(mileage_km) - min(mileage_km) as daily_distance_km,
        max(mileage_km) as end_of_day_mileage,

        -- Alerts (example business logic)
        case
            when max(engine_temp_celsius) > 100 then true
            else false
        end as high_temp_alert,

        case
            when min(battery_voltage) < 11.5 then true
            else false
        end as low_battery_alert,

        current_timestamp() as dbt_updated_at

    from telemetry
    group by
        vin,
        to_date(telemetry_timestamp)
)

select * from daily_summary
