-- One row per app session, with the furthest funnel step it reached and whether it ended in an order.
with events as (

    select * from {{ ref('stg_s3_app_events') }}
    where funnel_step is not null

),

sessions as (

    select
        session_id,
        min(user_id)                        as user_id,
        min(event_timestamp)                as session_start_at,
        min(device_platform)                as device_platform,
        min(city)                           as city,
        min(app_version)                    as app_version,
        count(*)                            as event_count,
        max(funnel_step)                    as furthest_funnel_step,
        count_if(funnel_step = 1) > 0       as reached_app_opened,
        count_if(funnel_step = 2) > 0       as reached_restaurant_viewed,
        count_if(funnel_step = 3) > 0       as reached_item_added,
        count_if(funnel_step = 4) > 0       as reached_checkout_started,
        count_if(funnel_step = 5) > 0       as reached_order_placed,
        max(order_id)                       as order_id,
        max(promo_code)                     as promo_code,
        max(cart_value)                     as max_cart_value
    from events
    group by 1

)

select
    *,
    {{ local_date('session_start_at') }}    as session_date,
    reached_order_placed                    as is_converted
from sessions
