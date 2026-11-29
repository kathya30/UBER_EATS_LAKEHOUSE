-- Rates must be valid proportions. Returns offending rows.
select 'scorecard' as model, merchant_id as id
from {{ ref('mart_merchant_sla_scorecard') }}
where cancel_rate not between 0 and 1 or sla_met_rate not between 0 and 1
   or sla_met_orders > delivered_orders
union all
select 'city_daily', concat(placed_date, '|', city)
from {{ ref('mart_city_daily_kpis') }}
where cancel_rate not between 0 and 1 or sla_met_rate not between 0 and 1
