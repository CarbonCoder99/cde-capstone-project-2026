-- The daily profitability mart must add up to fct_orders exactly: no order lost or counted twice
-- by the city/cuisine grouping.
with fact as (

    select
        count(*)                            as orders,
        count_if(is_delivered)              as delivered,
        coalesce(sum(contribution_margin), 0) as margin
    from {{ ref('fct_orders') }}

),

mart as (

    select
        sum(orders_placed)                  as orders,
        sum(orders_delivered)               as delivered,
        sum(contribution_margin)            as margin
    from {{ ref('mart_order_profitability_daily') }}

)

select fact.orders, mart.orders as mart_orders, fact.margin, mart.margin as mart_margin
from fact
cross join mart
where fact.orders <> mart.orders
   or fact.delivered <> mart.delivered
   or abs(fact.margin - mart.margin) > 0.01
