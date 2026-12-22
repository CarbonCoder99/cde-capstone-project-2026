{{ config(severity='warn') }}
-- The money actually collected should equal the order total for every order with a succeeded payment.
select order_id, total_amount, amount_settled
from {{ ref('fct_orders') }}
where has_succeeded_payment
  and abs(amount_settled - total_amount) > 0.01
