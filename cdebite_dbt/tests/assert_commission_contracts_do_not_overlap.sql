-- If two contracts for one restaurant overlapped, joining orders to contracts by date would
-- double-count commission. Returns every overlapping pair.
select
    a.restaurant_id,
    a.contract_id as contract_a,
    b.contract_id as contract_b
from {{ ref('stg_gsheets_restaurant_commission_contracts') }} as a
inner join {{ ref('stg_gsheets_restaurant_commission_contracts') }} as b
    on a.restaurant_id = b.restaurant_id
   and a.contract_id < b.contract_id
   and a.effective_from <= b.effective_to
   and b.effective_from <= a.effective_to
