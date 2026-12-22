{{ config(severity='warn') }}
-- A courier's pings for an order should come from the courier assigned to that order.
select p.ping_id, p.order_id, p.courier_id as ping_courier, o.courier_id as order_courier
from {{ ref('stg_s3_driver_gps_pings') }} as p
inner join {{ ref('stg_postgres_orders') }} as o on o.order_id = p.order_id
where p.courier_id is distinct from o.courier_id
