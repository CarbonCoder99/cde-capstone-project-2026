-- One row per order line, with the order's context for menu and category analysis.
select
    i.order_item_id,
    i.order_id,
    o.user_id,
    o.restaurant_id,
    {{ local_date('o.placed_at') }}     as placed_date,
    o.order_status,
    o.is_delivered,
    i.item_name,
    i.item_category,
    i.quantity,
    i.unit_price,
    i.line_total
from {{ ref('stg_postgres_order_items') }} as i
inner join {{ ref('stg_postgres_orders') }} as o on o.order_id = i.order_id
