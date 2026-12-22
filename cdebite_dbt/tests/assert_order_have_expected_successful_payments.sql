{{ config(severity='warn') }}
-- Hypothesis from profiling: every non-cancelled order has exactly ONE succeeded payment
-- (retries are failed attempts), and a cancelled order has none. A warning here means the
-- revenue logic in the marts needs another look.
with payments as (

    select order_id, count_if(is_succeeded) as succeeded_payments
    from {{ ref('stg_postgres_payments') }}
    group by 1

)

select o.order_id, o.order_status, coalesce(p.succeeded_payments, 0) as succeeded_payments
from {{ ref('stg_postgres_orders') }} as o
left join payments as p on p.order_id = o.order_id
where (not o.is_cancelled and coalesce(p.succeeded_payments, 0) <> 1)
   or (o.is_cancelled and coalesce(p.succeeded_payments, 0) <> 0)