-- One row per payment ATTEMPT. An order can have a failed attempt followed by
-- a successful retry, so never sum payments without filtering on is_succeeded.

with source as (

    select * from {{ source('raw', 'postgres_payments') }}

),

latest as (

    select * from source
    qualify row_number() over (
        partition by payment_id
        order by updated_at desc, _load_date desc, _loaded_at desc
    ) = 1

),

cleaned as (

    select
        payment_id,
        order_id,
        lower(trim(payment_method))     as payment_method,
        lower(trim(payment_status))     as payment_status,
        amount,
        upper(trim(currency))           as currency,
        trim(provider_txn_ref)          as provider_txn_ref,
        attempt_number,
        created_at,
        updated_at,
        _loaded_at
    from latest

)

select
    *,
    payment_status = 'succeeded'        as is_succeeded
from cleaned