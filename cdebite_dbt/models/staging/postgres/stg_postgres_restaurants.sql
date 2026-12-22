-- One row per restaurant, taken from the most recent daily snapshot.
with source as (

    select * from {{ source('raw', 'postgres_restaurants') }}

),

latest_snapshot as (

    select * from source
    qualify _load_date = max(_load_date) over ()

)

select
    restaurant_id,
    trim(restaurant_name)               as restaurant_name,
    initcap(trim(cuisine_type))         as cuisine_type,
    initcap(trim(city))                 as city,
    trim(street_address)                as street_address,
    latitude,
    longitude,
    avg_prep_time_mins,
    is_active,
    created_at,
    updated_at,
    _loaded_at
from latest_snapshot