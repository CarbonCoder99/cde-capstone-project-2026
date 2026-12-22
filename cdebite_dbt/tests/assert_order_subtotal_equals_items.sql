-- An order's subtotal must equal the sum of its lines.
with items as (

    select order_id, sum(line_total) as items_total
    from {{ ref('stg_postgres_order_items') }}
    group by 1

)

select o.order_id, o.subtotal_amount, i.items_total
from {{ ref('stg_postgres_orders') }} as o
inner join items as i on i.order_id = o.order_id
where abs(o.subtotal_amount - i.items_total) > 0.01