-- Support refunds per order. Only APPROVED refunds are a realised cost; pending ones are exposure.
select
    order_id,
    count(*)                                                        as refund_tickets,
    sum(case when is_approved then refund_amount else 0 end)        as approved_refund_amount,
    sum(case when not is_approved then refund_amount else 0 end)    as pending_refund_amount,
    min(reason)                                                     as refund_reason
from {{ ref('stg_gsheets_support_refunds_disputes') }}
group by 1
