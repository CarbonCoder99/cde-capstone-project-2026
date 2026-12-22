-- One row per courier shift: what the courier was PAID for the whole shift versus how much of it
-- was spent delivering. idle_cost is the base pay for time not spent on an order, a measure of
-- shift coverage that is not visible at the single-order level.
with shifts as (

    select * from {{ ref('stg_gsheets_courier_shifts_incentives') }}

),

deliveries as (

    select
        shift_id,
        count(*)                        as orders_delivered,
        sum(transit_minutes)            as delivery_minutes,
        sum(courier_base_cost)          as attributed_base_cost,
        sum(courier_peak_bonus)         as bonus_pay,
        count_if(is_peak_order)         as peak_orders
    from {{ ref('int_order_courier_cost') }}
    where shift_id is not null
    group by 1

),

combined as (

    select
        s.shift_id,
        s.courier_id,
        s.city,
        s.vehicle_type,
        {{ local_date('s.shift_start_at') }}        as shift_date,
        s.shift_start_at,
        s.shift_end_at,
        s.shift_hours,
        s.base_hourly_rate,
        s.peak_bonus_per_order,
        coalesce(d.orders_delivered, 0)             as orders_delivered,
        coalesce(d.peak_orders, 0)                  as peak_orders,
        coalesce(d.delivery_minutes, 0)             as delivery_minutes,
        round(s.shift_hours * s.base_hourly_rate, 2)    as base_pay,
        coalesce(d.bonus_pay, 0)                    as bonus_pay,
        coalesce(d.attributed_base_cost, 0)         as attributed_base_cost
    from shifts as s
    left join deliveries as d on d.shift_id = s.shift_id

)

select
    *,
    base_pay + bonus_pay                                    as total_pay,
    orders_delivered / nullif(shift_hours, 0)               as orders_per_hour,
    delivery_minutes / 60.0 / nullif(shift_hours, 0)        as utilization_rate,
    base_pay - attributed_base_cost                         as idle_cost
from combined
