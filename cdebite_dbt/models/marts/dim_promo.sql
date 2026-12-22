-- Promo codes with their campaign rules from the marketing sheet.
select
    promo_code,
    campaign_promo_id,
    campaign_name,
    discount_type,
    discount_value,
    min_order_subtotal,
    start_date,
    end_date,
    target_city,
    is_all_cities
from {{ ref('stg_gsheets_marketing_campaigns_promos') }}
