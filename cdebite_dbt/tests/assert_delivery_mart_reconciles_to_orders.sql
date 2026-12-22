with fact as (

    select count(*) as orders, count_if(is_late) as late
    from {{ ref('fct_orders') }}

),

mart as (

    select sum(orders_placed) as orders, sum(late_orders) as late
    from {{ ref('mart_delivery_performance_daily') }}

)

select fact.orders, mart.orders as mart_orders, fact.late, mart.late as mart_late
from fact
cross join mart
where fact.orders <> mart.orders or fact.late <> mart.late
