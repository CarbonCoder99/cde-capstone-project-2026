-- Answers: "Why are deliveries late, or cancelled?"
-- Grain: local order date x city x cuisine x peak/off-peak. Each late order is assigned ONE primary
-- driver (shift coverage, restaurant prep, courier transit, peak congestion, other); the rules are in
-- fct_orders and the thresholds in dbt_project.yml.
select
    placed_date,
    city,
    cuisine_type,
    is_peak_hour_order,
    count(*)                                                    as orders_placed,
    count_if(is_delivered)                                      as orders_delivered,
    count_if(is_cancelled)                                      as orders_cancelled,
    avg(case when is_delivered then acceptance_minutes end)     as avg_acceptance_minutes,
    avg(case when is_delivered then prep_minutes end)           as avg_prep_minutes,
    avg(case when is_delivered then transit_minutes end)        as avg_transit_minutes,
    avg(case when is_delivered then total_delivery_minutes end) as avg_total_delivery_minutes,
    count_if(is_late)                                           as late_orders,
    count_if(is_late) / nullif(count_if(is_delivered), 0)       as late_rate,
    count_if(delay_driver = 'no_shift_coverage')                as late_no_shift_coverage,
    count_if(delay_driver = 'restaurant_prep')                  as late_restaurant_prep,
    count_if(delay_driver = 'courier_transit')                  as late_courier_transit,
    count_if(delay_driver = 'peak_congestion')                  as late_peak_congestion,
    count_if(delay_driver = 'other')                            as late_other,
    count_if(is_cancelled) / nullif(count(*), 0)                as cancellation_rate
from {{ ref('fct_orders') }}
group by 1, 2, 3, 4
