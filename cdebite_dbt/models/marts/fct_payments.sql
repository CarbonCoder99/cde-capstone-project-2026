-- One row per payment ATTEMPT, for retry and failure analysis. Never sum amount here to get revenue:
-- use fct_orders.amount_settled, which counts only the succeeded attempt.
select
    p.payment_id,
    p.order_id,
    o.user_id,
    {{ local_date('p.created_at') }}    as payment_date,
    p.payment_method,
    p.payment_status,
    p.is_succeeded,
    p.attempt_number,
    p.attempt_number > 1                as is_retry,
    p.amount,
    p.currency,
    p.created_at,
    o.order_status
from {{ ref('stg_postgres_payments') }} as p
inner join {{ ref('stg_postgres_orders') }} as o on o.order_id = p.order_id
