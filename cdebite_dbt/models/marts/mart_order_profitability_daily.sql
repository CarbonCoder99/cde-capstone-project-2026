-- Answers: "What is our net contribution margin, and where does it come from?"
-- Grain: local order date x restaurant city x cuisine. Money columns cover DELIVERED orders only
-- (revenue is recognised on delivery). In-flight orders are counted but carry no revenue yet.
select
    placed_date,
    city,
    cuisine_type,
    count(*)                                                                as orders_placed,
    count_if(is_delivered)                                                  as orders_delivered,
    count_if(is_cancelled)                                                  as orders_cancelled,
    count_if(not is_terminal)                                               as orders_in_flight,
    coalesce(sum(case when is_delivered then subtotal_amount end), 0)       as gmv_delivered,
    coalesce(sum(case when is_delivered then commission_amount end), 0)     as commission_revenue,
    coalesce(sum(case when is_delivered then delivery_fee end), 0)          as delivery_fee_revenue,
    coalesce(sum(case when is_delivered then discount_amount end), 0)       as promo_discounts,
    coalesce(sum(case when is_delivered then courier_cost end), 0)          as courier_cost,
    coalesce(sum(case when is_delivered then approved_refund_amount end), 0) as approved_refunds,
    coalesce(sum(contribution_margin), 0)                                   as contribution_margin,
    coalesce(sum(contribution_margin), 0) / nullif(count_if(is_delivered), 0)   as margin_per_delivered_order,
    coalesce(sum(contribution_margin), 0)
        / nullif(sum(case when is_delivered then subtotal_amount end), 0)   as margin_pct_of_gmv
from {{ ref('fct_orders') }}
group by 1, 2, 3
