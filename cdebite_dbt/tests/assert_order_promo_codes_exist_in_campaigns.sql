-- Every promo code used on an order must be a known campaign (after case normalisation).
select o.order_id, o.promo_code
from {{ ref('stg_postgres_orders') }} as o
left join {{ ref('stg_gsheets_marketing_campaigns_promos') }} as p on p.promo_code = o.promo_code
where o.promo_code is not null
  and p.promo_code is null
