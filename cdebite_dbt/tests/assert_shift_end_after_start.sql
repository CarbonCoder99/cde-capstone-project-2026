select shift_id, shift_start_at, shift_end_at
from {{ ref('stg_gsheets_courier_shifts_incentives') }}
where shift_end_at <= shift_start_at
