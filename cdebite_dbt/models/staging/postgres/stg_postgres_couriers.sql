-- One row per courier, taken from the most recent daily snapshot.
with source as (

    select * from {{ source('raw', 'postgres_couriers') }}

),

latest_snapshot as (

    select * from source
    qualify _load_date = max(_load_date) over ()

)

select
    courier_id,
    trim(full_name)                     as full_name,
    trim(phone_number)                  as phone_number,
    initcap(trim(city))                 as city,
    lower(trim(vehicle_type))           as vehicle_type,
    created_at,
    _loaded_at
from latest_snapshot