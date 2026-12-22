-- One row per promo code. Codes are upper-cased so they join to orders and events.
with source as (

    select * from {{ source('raw', 'gsheets_marketing_campaigns_promos') }}

),

latest_snapshot as (

    select * from source
    qualify _load_date = max(_load_date) over ()

),

parsed as (

    select
        {{ clean_text('campaign_promo_id') }}           as campaign_promo_id,
        trim(campaign_name)                             as campaign_name,
        nullif(upper(trim(promo_code)), '')             as promo_code,
        lower(trim(discount_type))                      as discount_type,
        {{ parse_decimal('discount_value') }}           as discount_value,
        {{ parse_decimal('min_order_subtotal') }}       as min_order_subtotal,
        {{ parse_date('start_date') }}                  as start_date,
        {{ parse_date('end_date') }}                    as end_date,
        case
            when upper(trim(target_city)) = 'ALL' then 'ALL'
            else initcap(trim(target_city))
        end                                             as target_city,
        _loaded_at
    from latest_snapshot

)

select
    *,
    target_city = 'ALL' as is_all_cities
from parsed