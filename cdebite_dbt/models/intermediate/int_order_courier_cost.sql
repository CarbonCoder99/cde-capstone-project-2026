-- What the courier cost for each DELIVERED order.
--   base cost  = minutes on the road (pickup -> delivery) x the hourly rate of the shift the courier
--                was working at pickup time
--   peak bonus = the shift's bonus per order, paid when the order was placed in a peak hour
-- If no shift covers the pickup (a shift COVERAGE GAP) we fall back to the average rate and flag it,
-- so cost is never silently zero.
with delivered as (

    select
        o.order_id,
        o.courier_id,
        o.placed_at,
        o.picked_up_at,
        t.transit_minutes
    from {{ ref('stg_postgres_orders') }} as o
    inner join {{ ref('int_order_timings') }} as t on t.order_id = o.order_id
    where o.is_delivered
      and o.courier_id is not null

),

matched as (

    select
        d.order_id,
        s.shift_id,
        s.base_hourly_rate,
        s.peak_bonus_per_order,
        row_number() over (partition by d.order_id order by s.shift_start_at desc) as rn
    from delivered as d
    inner join {{ ref('stg_gsheets_courier_shifts_incentives') }} as s
        on  s.courier_id = d.courier_id
        and d.picked_up_at >= s.shift_start_at
        and d.picked_up_at <  s.shift_end_at

),

best_shift as (

    select * from matched where rn = 1

),

fallback as (

    select
        avg(base_hourly_rate)       as avg_hourly_rate,
        avg(peak_bonus_per_order)   as avg_peak_bonus
    from {{ ref('stg_gsheets_courier_shifts_incentives') }}

),

priced as (

    select
        d.order_id,
        d.courier_id,
        b.shift_id,
        b.shift_id is not null                                      as has_shift_match,
        d.transit_minutes,
        coalesce(b.base_hourly_rate, f.avg_hourly_rate)             as hourly_rate_used,
        coalesce(h.is_peak_hour, false)                             as is_peak_order,
        case
            when coalesce(h.is_peak_hour, false)
                then coalesce(b.peak_bonus_per_order, f.avg_peak_bonus)
            else 0
        end                                                         as peak_bonus_used
    from delivered as d
    left join best_shift as b on b.order_id = d.order_id
    cross join fallback as f
    left join {{ ref('int_hourly_demand') }} as h
        on h.hour_of_day = {{ local_hour('d.placed_at') }}

)

select
    order_id,
    courier_id,
    shift_id,
    has_shift_match,
    transit_minutes,
    hourly_rate_used,
    is_peak_order,
    round(transit_minutes / 60.0 * hourly_rate_used, 2)                                  as courier_base_cost,
    round(peak_bonus_used, 2)                                                            as courier_peak_bonus,
    round(transit_minutes / 60.0 * hourly_rate_used, 2) + round(peak_bonus_used, 2)      as courier_cost
from priced
