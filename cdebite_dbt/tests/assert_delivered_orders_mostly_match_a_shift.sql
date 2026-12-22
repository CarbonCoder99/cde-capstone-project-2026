{{ config(severity='warn') }}
-- If many delivered orders fall outside any recorded shift, either shifts are missing from the sheet
-- or the sheet's timestamps are in a different timezone than assumed. Returns a row when the share
-- of delivered orders matched to a shift is below min_shift_match_rate.
with delivered as (

    select
        count(*)                                        as delivered_orders,
        count_if(coalesce(has_shift_match, false))      as matched_orders
    from {{ ref('fct_orders') }}
    where is_delivered
)

select delivered_orders, matched_orders, matched_orders / nullif(delivered_orders, 0) as match_rate
from delivered
where matched_orders / nullif(delivered_orders, 0) < {{ var('min_shift_match_rate') }}
