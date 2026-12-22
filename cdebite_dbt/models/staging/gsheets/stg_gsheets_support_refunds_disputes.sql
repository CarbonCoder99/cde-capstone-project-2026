-- One row per support ticket (a refund or dispute raised against an order).
with source as (

    select * from {{ source('raw', 'gsheets_support_refunds_disputes') }}

),

latest_snapshot as (

    select * from source
    qualify _load_date = max(_load_date) over ()

)

select
    {{ clean_text('ticket_id') }}                       as ticket_id,
    {{ clean_text('order_id') }}                        as order_id,
    lower(trim(reason))                                 as reason,
    {{ parse_decimal('refund_amount') }}                as refund_amount,
    lower(trim(status))                                 as status,
    {{ parse_timestamp('created_at') }}                 as created_at,
    lower(trim(status)) = 'approved'                    as is_approved,
    _loaded_at
from latest_snapshot