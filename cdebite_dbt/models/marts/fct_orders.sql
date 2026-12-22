-- One row per order: the central fact table. Everything about an order's timing, money and
-- outcome in one place. See _marts_models.yml for the definition of each measure.
--
-- Contribution margin (DELIVERED orders only; revenue is recognised on delivery):
--     commission + delivery fee - promo discount - courier cost - approved refunds
-- Assumptions: the platform funds promo discounts; commission is charged on the food subtotal.
with orders as (

    select * from {{ ref('stg_postgres_orders') }}

),

restaurants as (

    select restaurant_id, city as restaurant_city, cuisine_type, avg_prep_time_mins
    from {{ ref('stg_postgres_restaurants') }}

),

promos as (

    select promo_code, discount_type, discount_value, min_order_subtotal
    from {{ ref('stg_gsheets_marketing_campaigns_promos') }}

),

user_sequence as (

    select
        order_id,
        row_number() over (partition by user_id order by placed_at, order_id) as user_order_sequence
    from orders

),

joined as (

    select
        o.order_id,
        o.user_id,
        o.restaurant_id,
        o.courier_id,
        o.promo_code,
        cm.contract_id,
        cc.shift_id,
        {{ local_date('o.placed_at') }}                     as placed_date,
        {{ local_hour('o.placed_at') }}                     as placed_local_hour,
        coalesce(h.is_peak_hour, false)                     as is_peak_hour_order,

        o.order_status,
        o.is_delivered,
        o.is_cancelled,
        o.is_terminal,
        o.has_promo,
        us.user_order_sequence,
        us.user_order_sequence = 1                          as is_first_order,
        r.restaurant_city                                   as city,
        r.cuisine_type,

        o.placed_at,
        o.preparing_at,
        o.picked_up_at,
        o.delivered_at,
        o.cancelled_at,

        t.acceptance_minutes,
        t.prep_minutes,
        t.transit_minutes,
        t.total_delivery_minutes,
        t.minutes_to_cancel,
        r.avg_prep_time_mins                                as restaurant_expected_prep_minutes,
        t.prep_minutes - r.avg_prep_time_mins               as prep_overrun_minutes,
        o.is_delivered
            and t.total_delivery_minutes > {{ var('late_threshold_minutes') }}  as is_late,

        coalesce(p.payment_attempts, 0)                     as payment_attempts,
        coalesce(p.failed_attempts, 0)                      as failed_payment_attempts,
        coalesce(p.succeeded_attempts, 0) > 0               as has_succeeded_payment,
        p.settled_payment_method,
        coalesce(p.amount_settled, 0)                       as amount_settled,

        o.subtotal_amount,
        o.delivery_fee,
        o.discount_amount,
        o.total_amount,
        cm.commission_rate,
        cm.commission_amount,
        cc.has_shift_match,
        cc.courier_base_cost,
        cc.courier_peak_bonus,
        cc.courier_cost,
        coalesce(rf.refund_tickets, 0)                      as refund_tickets,
        coalesce(rf.approved_refund_amount, 0)              as approved_refund_amount,
        coalesce(rf.pending_refund_amount, 0)               as pending_refund_amount,

        case
            when o.promo_code is null or pr.promo_code is null then null
            when o.subtotal_amount < pr.min_order_subtotal then 0
            when pr.discount_type = 'percentage' then round(o.subtotal_amount * pr.discount_value / 100.0, 2)
            when pr.discount_type = 'fixed_amount' then pr.discount_value
        end                                                 as expected_discount_amount,

        g.gps_ping_count,
        g.avg_speed_kmh
    from orders as o
    left join restaurants as r              on r.restaurant_id = o.restaurant_id
    left join promos as pr                  on pr.promo_code = o.promo_code
    left join user_sequence as us           on us.order_id = o.order_id
    left join {{ ref('int_order_timings') }} as t       on t.order_id = o.order_id
    left join {{ ref('int_order_payments') }} as p      on p.order_id = o.order_id
    left join {{ ref('int_order_commission') }} as cm   on cm.order_id = o.order_id
    left join {{ ref('int_order_courier_cost') }} as cc on cc.order_id = o.order_id
    left join {{ ref('int_order_refunds') }} as rf      on rf.order_id = o.order_id
    left join {{ ref('int_order_gps') }} as g           on g.order_id = o.order_id
    left join {{ ref('int_hourly_demand') }} as h
        on h.hour_of_day = {{ local_hour('o.placed_at') }}

)

select
    *,
    case
        when not is_delivered then null
        when not is_late then 'on_time'
        when not coalesce(has_shift_match, false) then 'no_shift_coverage'
        when prep_overrun_minutes > {{ var('prep_overrun_minutes') }} then 'restaurant_prep'
        when transit_minutes > {{ var('slow_transit_minutes') }} then 'courier_transit'
        when is_peak_hour_order then 'peak_congestion'
        else 'other'
    end                                                     as delay_driver,
    case when is_delivered then commission_amount + delivery_fee end    as platform_revenue,
    is_delivered and courier_cost is null                               as courier_cost_missing,
    case
        when is_delivered then
            coalesce(commission_amount, 0) + delivery_fee - discount_amount
            - coalesce(courier_cost, 0) - approved_refund_amount
    end                                                     as contribution_margin,
    discount_amount - expected_discount_amount              as discount_variance
from joined
