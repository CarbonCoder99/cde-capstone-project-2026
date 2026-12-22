-- One row per commission contract. A restaurant has several contracts over time; an order must be
-- priced with the contract that was in force on the day it was placed (see the intermediate layer).
-- effective_to = 2099-12-31 is the "still running" marker.
with source as (

    select * from {{ source('raw', 'gsheets_restaurant_commission_contracts') }}

),

latest_snapshot as (

    select * from source
    qualify _load_date = max(_load_date) over ()

),

parsed as (

    select
        {{ clean_text('contract_id') }}                 as contract_id,
        {{ clean_text('restaurant_id') }}               as restaurant_id,
        trim(restaurant_name)                           as restaurant_name,
        {{ parse_decimal('commission_pct') }}           as commission_pct,
        {{ parse_decimal('onboarding_fee') }}           as onboarding_fee,
        {{ parse_date('effective_from') }}              as effective_from,
        {{ parse_date('effective_to') }}                as effective_to,
        _loaded_at
    from latest_snapshot

)

select
    *,
    commission_pct / 100.0                              as commission_rate,
    effective_to >= '2099-01-01'::date                  as is_open_ended
from parsed