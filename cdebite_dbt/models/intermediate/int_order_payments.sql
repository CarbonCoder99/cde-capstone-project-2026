-- Collapses payment ATTEMPTS to one row per order, so joining to orders never multiplies rows.
select
    order_id,
    count(*)                                                       as payment_attempts,
    count_if(not is_succeeded)                                     as failed_attempts,
    count_if(is_succeeded)                                         as succeeded_attempts,
    max(case when is_succeeded then payment_id end)                as settled_payment_id,
    max(case when is_succeeded then payment_method end)            as settled_payment_method,
    sum(case when is_succeeded then amount else 0 end)             as amount_settled
from {{ ref('stg_postgres_payments') }}
group by 1
