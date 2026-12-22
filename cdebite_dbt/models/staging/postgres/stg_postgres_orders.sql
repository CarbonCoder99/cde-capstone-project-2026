-- One row per order. Promo codes are normalised: the source mixes
-- 'VIP25' and 'vip25', which would otherwise split every promo analysis in two.
with source as (

    select * from {{ source('raw', 'postgres_orders') }}

),

latest as (

    select * from source
    qualify row_number() over (
        partition by order_id
        order by updated_at desc, _load_date desc, _loaded_at desc
    ) = 1

),

cleaned as (

    select
        order_id,
        user_id,
        restaurant_id,
        courier_id,
        nullif(upper(trim(promo_code)), '')     as promo_code,
        lower(trim(order_status))               as order_status,
        subtotal_amount,
        delivery_fee,
        discount_amount,
        total_amount,
        delivery_latitude,
        delivery_longitude,
        placed_at,
        preparing_at,
        picked_up_at,
        delivered_at,
        cancelled_at,
        updated_at,
        _loaded_at
    from latest

)

select
    *,
    order_status = 'delivered'                      as is_delivered,
    order_status = 'cancelled'                      as is_cancelled,
    order_status in ('delivered', 'cancelled')      as is_terminal,
    promo_code is not null                          as has_promo
from cleaned