-- Grain check: one row per (placed_date, city).
select placed_date, city, count(*) as n
from {{ ref('mart_city_daily_kpis') }}
group by placed_date, city
having count(*) > 1
