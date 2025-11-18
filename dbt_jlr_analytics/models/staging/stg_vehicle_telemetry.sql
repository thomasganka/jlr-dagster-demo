{{
    config(
        materialized='view',
        tags=['staging', 'telemetry', 'snowflake']
    )
}}

with source as (
    select * from {{ source('raw', 'vehicle_telemetry') }}
),

cleaned as (
    select
        vin,
        cast(timestamp as timestamp) as telemetry_timestamp,
        cast(latitude as float) as latitude,
        cast(longitude as float) as longitude,
        cast(engine_temp_celsius as float) as engine_temp_celsius,
        cast(rpm as integer) as rpm,
        cast(fuel_level_pct as float) as fuel_level_pct,
        cast(battery_voltage as float) as battery_voltage,
        cast(mileage_km as float) as mileage_km
    from source
    where vin is not null
        and timestamp is not null
)

select * from cleaned
