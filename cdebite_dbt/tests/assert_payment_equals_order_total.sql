{{ config(severity='warn') }}


-- Each payment attempt should be for the full order total.


select p.payment_id, p.order_id, p.amount, o.total_amount
from {{ ref('stg_postgres_payments') }} as p
inner join {{ ref('stg_postgres_orders') }} as o on o.order_id = p.order_id
where abs(p.amount - o.total_amount) > 0.01