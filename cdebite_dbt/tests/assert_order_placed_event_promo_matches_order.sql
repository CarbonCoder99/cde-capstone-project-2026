{{ config(severity='warn') }}
-- The promo code recorded by the app at order time should be the one on the order.
select e.event_id, e.order_id, e.promo_code as event_promo, o.promo_code as order_promo
from {{ ref('stg_s3_app_events') }} as e
inner join {{ ref('stg_postgres_orders') }} as o on o.order_id = e.order_id
where e.event_name = 'order_placed'
  and e.promo_code is distinct from o.promo_code
