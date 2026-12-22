{{ config(severity='warn') }}
select t.ticket_id, t.order_id, t.created_at as ticket_created_at, o.placed_at
from {{ ref('stg_gsheets_support_refunds_disputes') }} as t
inner join {{ ref('stg_postgres_orders') }} as o on o.order_id = t.order_id
where t.created_at < o.placed_at
