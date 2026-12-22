-- Answers: "Which promotions drive repeat business, and which are one-off discount hunting?"
-- One row per promo code, plus a NO_PROMO baseline for comparison. Customer metrics use DELIVERED
-- orders. A "repeat user" has more than one delivered order in the data.
with delivered as (

    select
        *,
        coalesce(promo_code, 'NO_PROMO') as promo_key
    from {{ ref('fct_orders') }}
    where is_delivered

),

user_orders as (

    select user_id, count(*) as delivered_orders
    from delivered
    group by 1

),

all_orders as (

    select
        coalesce(promo_code, 'NO_PROMO')    as promo_key,
        count(*)                            as orders_placed,
        count_if(is_cancelled)              as orders_cancelled
    from {{ ref('fct_orders') }}
    group by 1

),

by_promo as (

    select
        d.promo_key,
        count(*)                                                            as orders_delivered,
        count(distinct d.user_id)                                           as unique_users,
        count(distinct case when d.is_first_order then d.user_id end)       as users_acquired_with_promo,
        count(distinct case when u.delivered_orders > 1 then d.user_id end) as repeat_users,
        sum(d.subtotal_amount)                                              as gmv,
        avg(d.subtotal_amount)                                              as avg_order_value,
        sum(d.discount_amount)                                              as discount_given,
        avg(d.discount_amount)                                              as avg_discount,
        avg(d.expected_discount_amount)                                     as avg_expected_discount,
        count_if(abs(d.discount_variance) <= 0.01)                          as orders_matching_campaign_rule,
        sum(d.contribution_margin)                                          as contribution_margin,
        avg(d.contribution_margin)                                          as margin_per_order
    from delivered as d
    inner join user_orders as u on u.user_id = d.user_id
    group by 1

)

select
    b.promo_key                                                             as promo_code,
    p.campaign_name,
    p.discount_type,
    p.discount_value,
    p.min_order_subtotal,
    p.target_city,
    a.orders_placed,
    a.orders_cancelled,
    b.orders_delivered,
    b.unique_users,
    b.users_acquired_with_promo,
    b.repeat_users,
    b.repeat_users / nullif(b.unique_users, 0)                              as repeat_user_rate,
    1 - b.repeat_users / nullif(b.unique_users, 0)                          as one_time_user_rate,
    b.gmv,
    b.avg_order_value,
    b.discount_given,
    b.avg_discount,
    b.avg_expected_discount,
    b.orders_matching_campaign_rule,
    b.contribution_margin,
    b.margin_per_order,
    b.contribution_margin / nullif(b.discount_given, 0)                     as margin_per_discount_euro
from by_promo as b
inner join all_orders as a on a.promo_key = b.promo_key
left join {{ ref('dim_promo') }} as p on p.promo_code = b.promo_key
