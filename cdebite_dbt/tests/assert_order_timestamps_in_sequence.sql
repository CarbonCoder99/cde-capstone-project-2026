-- An order cannot be prepared before it is placed, picked up before it is prepared, etc.
-- (comparisons with NULL timestamps are ignored, as in-flight orders legitimately have gaps)


select order_id, placed_at, preparing_at, picked_up_at, delivered_at
from {{ ref('stg_postgres_orders') }}
where preparing_at < placed_at
   or picked_up_at < preparing_at
   or delivered_at < picked_up_at