-- Courier tracking summary per order, from the (de-duplicated) GPS pings.
select
    order_id,
    count(*)                    as gps_ping_count,
    min(ping_timestamp)         as first_ping_at,
    max(ping_timestamp)         as last_ping_at,
    avg(speed_kmh)              as avg_speed_kmh,
    min(battery_pct)            as min_battery_pct
from {{ ref('stg_s3_driver_gps_pings') }}
group by 1
