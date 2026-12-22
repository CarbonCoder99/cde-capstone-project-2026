{{ config(severity='warn') }}
-- A delivered order with no cost is understated cost, so its margin is overstated.
select order_id, courier_id, picked_up_at
from {{ ref('fct_orders') }}
where courier_cost_missing
