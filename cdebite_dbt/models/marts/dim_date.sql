-- Calendar for 2026, built with a recursive query (no packages needed).
with recursive spine as (

    select cast('2026-01-01' as date) as date_day
    union all
    select date_day + 1 from spine where date_day < cast('2026-12-31' as date)

)

select
    date_day,
    year(date_day)                          as calendar_year,
    quarter(date_day)                       as calendar_quarter,
    month(date_day)                         as month_number,
    monthname(date_day)                     as month_name,
    day(date_day)                           as day_of_month,
    dayname(date_day)                       as day_name,
    date_trunc('week', date_day)            as week_start,
    date_trunc('month', date_day)           as month_start,
    dayname(date_day) in ('Sat', 'Sun')     as is_weekend
from spine
