-- Answers: "Where do users drop off between opening the app and receiving their order?"
-- Grain: local session date x device x city. Funnel steps come from app events; the leakage AFTER
-- checkout (failed payments, cancellations) comes from the linked order.
with sessions as (

    select * from {{ ref('fct_sessions') }}

),

orders as (

    select order_id, is_cancelled, is_delivered, failed_payment_attempts
    from {{ ref('fct_orders') }}

)

select
    s.session_date,
    s.device_platform,
    s.city,
    count(*)                                            as sessions,
    count_if(s.reached_restaurant_viewed)               as viewed_restaurant,
    count_if(s.reached_item_added)                      as added_item,
    count_if(s.reached_checkout_started)                as started_checkout,
    count_if(s.reached_order_placed)                    as placed_order,
    count_if(s.reached_order_placed) / nullif(count(*), 0)                              as session_to_order_rate,
    count_if(s.reached_checkout_started) / nullif(count_if(s.reached_item_added), 0)    as cart_to_checkout_rate,
    count_if(s.reached_order_placed) / nullif(count_if(s.reached_checkout_started), 0)  as checkout_to_order_rate,
    count_if(o.is_cancelled)                            as orders_cancelled,
    count_if(o.is_delivered)                            as orders_delivered,
    count_if(o.failed_payment_attempts > 0)             as orders_with_failed_payment,
    sum(s.max_cart_value)                               as total_cart_value
from sessions as s
left join orders as o on o.order_id = s.order_id
group by 1, 2, 3
