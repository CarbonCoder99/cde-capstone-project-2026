-- How long each stage of an order took, in minutes (second precision). NULL when a stage never
-- happened (e.g. a cancelled order has no pickup).
select
    order_id,
    datediff('second', placed_at,    preparing_at)  / 60.0   as acceptance_minutes,
    datediff('second', preparing_at, picked_up_at)  / 60.0   as prep_minutes,
    datediff('second', picked_up_at, delivered_at)  / 60.0   as transit_minutes,
    datediff('second', placed_at,    delivered_at)  / 60.0   as total_delivery_minutes,
    datediff('second', placed_at,    cancelled_at)  / 60.0   as minutes_to_cancel
from {{ ref('stg_postgres_orders') }}
