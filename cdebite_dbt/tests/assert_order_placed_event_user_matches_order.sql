{{ config(severity='warn') }}
select e.event_id, e.order_id, e.user_id as event_user, o.user_id as order_user
from {{ ref('stg_s3_app_events') }} as e
inner join {{ ref('stg_postgres_orders') }} as o on o.order_id = e.order_id
where e.event_name = 'order_placed'
  and e.user_id <> o.user_id
