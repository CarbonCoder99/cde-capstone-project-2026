-- Independent recomputation of the headline measure from its own components.
select order_id, contribution_margin
from {{ ref('fct_orders') }}
where is_delivered
  and abs(
        contribution_margin
        - (coalesce(commission_amount, 0) + delivery_fee - discount_amount
           - coalesce(courier_cost, 0) - approved_refund_amount)
      ) > 0.005
