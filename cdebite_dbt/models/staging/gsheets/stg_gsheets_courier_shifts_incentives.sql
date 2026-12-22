-- One row per courier shift, from the latest snapshot of the sheet. Text is parsed into types.
with source as (

    select * from {{ source('raw', 'gsheets_courier_shifts_incentives') }}

),

latest_snapshot as (

    select * from source
    qualify _load_date = max(_load_date) over ()

),

parsed as (

    select
        {{ clean_text('shift_id') }}                    as shift_id,
        {{ clean_text('courier_id') }}                  as courier_id,
        initcap(trim(city))                             as city,
        lower(trim(vehicle_type))                       as vehicle_type,
        {{ parse_timestamp('shift_start_ts') }}         as shift_start_at,
        {{ parse_timestamp('shift_end_ts') }}           as shift_end_at,
        {{ parse_decimal('base_hourly_rate') }}         as base_hourly_rate,
        {{ parse_decimal('peak_bonus_per_order') }}     as peak_bonus_per_order,
        _loaded_at
    from latest_snapshot

)

select
    *,
    datediff('minute', shift_start_at, shift_end_at) / 60.0 as shift_hours
from parsed