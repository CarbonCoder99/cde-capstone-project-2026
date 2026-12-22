-- Peak hours are DERIVED from the data rather than assumed: an hour of the (local) day is "peak"
-- when its order volume is at least peak_demand_ratio times the average active hour.
with orders as (

    select {{ local_hour('placed_at') }} as hour_of_day
    from {{ ref('stg_postgres_orders') }}

),

per_hour as (

    select hour_of_day, count(*) as orders
    from orders
    group by 1

),

with_average as (

    select *, avg(orders) over () as avg_orders_per_active_hour
    from per_hour

)

select
    hour_of_day,
    orders,
    orders / avg_orders_per_active_hour                                         as demand_ratio,
    orders >= {{ var('peak_demand_ratio') }} * avg_orders_per_active_hour       as is_peak_hour
from with_average
