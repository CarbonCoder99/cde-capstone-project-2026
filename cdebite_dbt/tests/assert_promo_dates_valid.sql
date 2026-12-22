select promo_code, start_date, end_date
from {{ ref('stg_gsheets_marketing_campaigns_promos') }}
where end_date < start_date
