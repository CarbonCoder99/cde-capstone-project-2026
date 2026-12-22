-- Couriers. Name and phone are personal data and are not exposed here.
select
    courier_id,
    city,
    vehicle_type,
    created_at
from {{ ref('stg_postgres_couriers') }}
