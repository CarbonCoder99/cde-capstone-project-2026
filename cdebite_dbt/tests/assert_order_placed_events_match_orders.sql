-- Profiling showed exactly one order_placed event per order (15,500 = 15,500).
-- If the counts ever diverge, events or orders went missing somewhere in the pipeline.
with events as (

    select count(*) as order_placed_events
    from {{ ref('stg_s3_app_events') }}
    where event_name = 'order_placed'

),

orders as (

    select count(*) as orders
    from {{ ref('stg_postgres_orders') }}

)

select events.order_placed_events, orders.orders
from events
cross join orders
where events.order_placed_events <> orders.orders
