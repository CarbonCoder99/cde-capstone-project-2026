-- One row per app event. event_properties (a JSON string) is unpacked into typed columns.
with source as (

    select * from {{ source('raw', 's3_app_events') }}

),

deduped as (

    -- retries would repeat an event_id; keep the first delivery
    select * from source
    qualify row_number() over (
        partition by event_id
        order by ingested_at, _load_date, _loaded_at
    ) = 1

),

parsed as (

    select *, try_parse_json(event_properties) as props
    from deduped

)

select
    event_id,
    session_id,
    user_id,
    order_id,
    restaurant_id,
    lower(trim(event_name))                         as event_name,
    case lower(trim(event_name))
        when 'app_opened'        then 1
        when 'restaurant_viewed' then 2
        when 'item_added'        then 3
        when 'checkout_started'  then 4
        when 'order_placed'      then 5
    end                                             as funnel_step,
    event_timestamp,
    cast(event_timestamp as date)                   as event_date,
    ingested_at,
    nullif(upper(trim(promo_code)), '')             as promo_code,
    lower(trim(device_platform))                    as device_platform,
    trim(app_version)                               as app_version,
    initcap(trim(city))                             as city,
    try_to_decimal(get_path(props, 'cart_value')::varchar, 18, 6) as cart_value,
    try_to_number(get_path(props, 'item_count')::varchar)         as item_count,
    _loaded_at
from parsed