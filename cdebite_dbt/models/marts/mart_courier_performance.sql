-- Courier scorecard: how much we pay for shift time versus how much of it is spent delivering.
with shifts as (

    select
        courier_id,
        count(*)                        as shifts,
        sum(shift_hours)                as shift_hours,
        sum(total_pay)                  as total_pay,
        sum(idle_cost)                  as idle_cost,
        sum(orders_delivered)           as orders_delivered_in_shifts,
        sum(delivery_minutes) / 60.0 / nullif(sum(shift_hours), 0)  as utilization_rate
    from {{ ref('fct_courier_shifts') }}
    group by 1

),

deliveries as (

    select
        courier_id,
        count_if(is_delivered)                                          as orders_delivered,
        avg(case when is_delivered then transit_minutes end)            as avg_transit_minutes,
        count_if(is_late) / nullif(count_if(is_delivered), 0)           as late_rate,
        count_if(is_delivered and not coalesce(has_shift_match, false)) as deliveries_outside_shifts
    from {{ ref('fct_orders') }}
    where courier_id is not null
    group by 1

)

select
    c.courier_id,
    c.city,
    c.vehicle_type,
    coalesce(s.shifts, 0)                   as shifts,
    coalesce(s.shift_hours, 0)              as shift_hours,
    coalesce(s.total_pay, 0)                as total_pay,
    coalesce(s.idle_cost, 0)                as idle_cost,
    s.utilization_rate,
    coalesce(d.orders_delivered, 0)         as orders_delivered,
    coalesce(d.deliveries_outside_shifts, 0) as deliveries_outside_shifts,
    d.avg_transit_minutes,
    d.late_rate,
    coalesce(d.orders_delivered, 0) / nullif(s.shift_hours, 0)  as orders_per_shift_hour
from {{ ref('dim_courier') }} as c
left join shifts as s on s.courier_id = c.courier_id
left join deliveries as d on d.courier_id = c.courier_id
