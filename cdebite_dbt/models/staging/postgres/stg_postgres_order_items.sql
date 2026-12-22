-- One row per order line. The source is append-only, but we still guard against reloads.
with source as (

    select * from {{ source('raw', 'postgres_order_items') }}

),

latest as (

    select * from source
    qualify row_number() over (
        partition by order_item_id
        order by _load_date desc, _loaded_at desc
    ) = 1

)

select
    order_item_id,
    order_id,
    trim(item_name)                     as item_name,
    initcap(trim(item_category))        as item_category,
    quantity,
    unit_price,
    line_total,
    created_at,
    _loaded_at
from latest