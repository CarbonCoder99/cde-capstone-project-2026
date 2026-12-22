{{ config(severity='warn') }}
select s.shift_id, s.courier_id, s.vehicle_type as shift_vehicle, c.vehicle_type as courier_vehicle
from {{ ref('stg_gsheets_courier_shifts_incentives') }} as s
inner join {{ ref('stg_postgres_couriers') }} as c on c.courier_id = s.courier_id
where s.vehicle_type <> c.vehicle_type
