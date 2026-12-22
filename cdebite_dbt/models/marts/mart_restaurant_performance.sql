-- Restaurant scorecard: volume, profitability, preparation reliability and quality.
select
    r.restaurant_id,
    r.restaurant_name,
    r.cuisine_type,
    r.city,
    r.current_commission_rate,
    count(*)                                                        as orders_placed,
    count_if(o.is_delivered)                                        as orders_delivered,
    count_if(o.is_cancelled) / nullif(count(*), 0)                  as cancellation_rate,
    coalesce(sum(case when o.is_delivered then o.subtotal_amount end), 0)  as gmv_delivered,
    coalesce(sum(o.commission_amount), 0)                           as commission_revenue,
    coalesce(sum(o.contribution_margin), 0)                         as contribution_margin,
    max(r.avg_prep_time_mins)                                       as expected_prep_minutes,
    avg(case when o.is_delivered then o.prep_minutes end)           as actual_avg_prep_minutes,
    avg(case when o.is_delivered then o.prep_overrun_minutes end)   as avg_prep_overrun_minutes,
    count_if(o.is_late) / nullif(count_if(o.is_delivered), 0)       as late_rate,
    count_if(o.refund_tickets > 0) / nullif(count_if(o.is_delivered), 0) as refund_rate,
    coalesce(sum(o.approved_refund_amount), 0)                      as approved_refunds
from {{ ref('dim_restaurant') }} as r
left join {{ ref('fct_orders') }} as o on o.restaurant_id = r.restaurant_id
group by 1, 2, 3, 4, 5
