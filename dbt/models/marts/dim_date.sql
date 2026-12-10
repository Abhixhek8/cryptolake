-- Calendar dimension generated from the data's own date range (no external seed needed).
with bounds as (
    select min(price_date) as d0, max(price_date) as d1 from {{ ref('stg_binance_klines') }}
),
spine as (
    select cast(unnest(generate_series(d0, d1, interval 1 day)) as date) as date_day from bounds
)
select
    date_day,
    year(date_day)                              as year,
    quarter(date_day)                           as quarter,
    month(date_day)                             as month,
    monthname(date_day)                         as month_name,
    cast(date_trunc('month', date_day) as date) as month_start,
    strftime(date_day, '%Y-%m')                 as year_month,
    weekofyear(date_day)                        as week_of_year,
    isodow(date_day)                            as day_of_week,
    dayname(date_day)                           as day_name,
    isodow(date_day) >= 6                       as is_weekend
from spine
