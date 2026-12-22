-- One row per GPS ping. The source repeats some pings (retries); keep the first one received.
with source as (

    select * from {{ source('raw', 's3_driver_gps_pings') }}

),

deduped as (

    select * from source
    qualify row_number() over (
        partition by ping_id
        order by received_at, _load_date, _loaded_at
    ) = 1

)

select
    ping_id,
    courier_id,
    order_id,
    ping_timestamp,
    cast(ping_timestamp as date)            as ping_date,
    received_at,
    latitude,
    longitude,
    speed_kmh,
    heading_deg,
    accuracy_m,
    lower(trim(courier_status))             as courier_status,
    battery_pct,
    _loaded_at
from deduped