{{ config(severity='warn') }}
-- A refund against an order that was cancelled or never delivered is suspicious.
select order_id, order_status, refund_tickets, approved_refund_amount, pending_refund_amount
from {{ ref('fct_orders') }}
where refund_tickets > 0
  and not is_delivered
