-- Customers. NO personal data: name, email and phone stay in staging. email_hash is a
-- pseudonymous key analysts can join on without seeing the address.
with orders as (

    select
        user_id,
        min(placed_at)          as first_order_at,
        count(*)                as lifetime_orders,
        count_if(is_delivered)  as lifetime_delivered_orders
    from {{ ref('stg_postgres_orders') }}
    group by 1

)

select
    u.user_id,
    u.email_hash,
    u.email_domain,
    u.city,
    u.signup_at,
    cast(u.signup_at as date)               as signup_date,
    u.account_status,
    u.is_active,
    o.first_order_at,
    coalesce(o.lifetime_orders, 0)          as lifetime_orders,
    coalesce(o.lifetime_delivered_orders, 0) as lifetime_delivered_orders
from {{ ref('stg_postgres_users') }} as u
left join orders as o on o.user_id = u.user_id
