-- Physical sanity limits for GPS pings (profiling showed all pings inside these).
select ping_id, latitude, longitude, speed_kmh, heading_deg, accuracy_m, battery_pct
from {{ ref('stg_s3_driver_gps_pings') }}
where latitude  not between 36.9 and 42.2      -- mainland Portugal
   or longitude not between -9.6 and -6.1
   or speed_kmh < 0 or speed_kmh > 120
   or heading_deg < 0 or heading_deg > 360
   or accuracy_m < 0
   or battery_pct < 0 or battery_pct > 100
