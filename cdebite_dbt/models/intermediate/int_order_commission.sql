-- Prices each order with the commission contract IN FORCE ON THE DAY IT WAS PLACED (local date).
-- Restaurants have changed terms mid-month, so a plain join on restaurant would be wrong.
-- Commission is charged on the food subtotal (before delivery fee and discount).
with orders as (

    select
        order_id,
        restaurant_id,
        subtotal_amount,
        {{ local_date('placed_at') }} as placed_local_date
    from {{ ref('stg_postgres_orders') }}

)

select
    o.order_id,
    c.contract_id,
    c.commission_pct,
    c.commission_rate,
    round(o.subtotal_amount * c.commission_rate, 2) as commission_amount
from orders as o
left join {{ ref('stg_gsheets_restaurant_commission_contracts') }} as c
    on  c.restaurant_id = o.restaurant_id
    and o.placed_local_date between c.effective_from and c.effective_to
