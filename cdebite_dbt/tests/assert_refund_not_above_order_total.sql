-- {{ config(severity='warn') }}
select t.ticket_id, t.order_id, t.refund_amount, o.total_amount
from {{ ref('stg_gsheets_support_refunds_disputes') }} as t
inner join {{ ref('stg_postgres_orders') }} as o on o.order_id = t.order_id
where t.refund_amount > o.total_amount
   or t.refund_amount < 0
