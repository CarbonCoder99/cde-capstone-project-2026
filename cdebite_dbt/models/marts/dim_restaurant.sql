-- Restaurants with their CURRENT commission terms (the contract with the latest start date).
with contracts as (

    select
        restaurant_id,
        contract_id,
        commission_rate,
        effective_from,
        sum(onboarding_fee) over (partition by restaurant_id)   as onboarding_fees_total,
        row_number() over (
            partition by restaurant_id order by effective_from desc
        )                                                       as recency
    from {{ ref('stg_gsheets_restaurant_commission_contracts') }}

),

current_contract as (

    select * from contracts where recency = 1

)

select
    r.restaurant_id,
    r.restaurant_name,
    r.cuisine_type,
    r.city,
    r.street_address,
    r.latitude,
    r.longitude,
    r.avg_prep_time_mins,
    r.is_active,
    r.created_at,
    c.contract_id                   as current_contract_id,
    c.commission_rate               as current_commission_rate,
    c.effective_from                as current_contract_start,
    c.onboarding_fees_total
from {{ ref('stg_postgres_restaurants') }} as r
left join current_contract as c on c.restaurant_id = r.restaurant_id
