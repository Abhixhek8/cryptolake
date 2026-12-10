-- Year x month return matrix for BTC using DuckDB's PIVOT.
-- Topics: PIVOT, filtering on data completeness (partial months excluded).
pivot (
    select year(month_start) as year,
           month(month_start) as month,
           round(month_return * 100, 1) as ret_pct
    from marts.mart_monthly_performance
    where ticker = 'BTC' and is_complete_month
)
on month
using first(ret_pct)
group by year
order by year;
