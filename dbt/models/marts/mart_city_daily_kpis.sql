-- Daily operations KPIs per city (feeds dashboards / Genie).
select
    placed_date,
    city,
    count(*)                                                        as orders_placed,
    count_if(order_status = 'Delivered')                            as delivered_orders,
    count_if(order_status = 'Cancelled')                            as cancelled_orders,
    round(count_if(order_status = 'Cancelled') / count(*), 4)       as cancel_rate,
    round(
        count_if(order_status = 'Delivered' and sla_met)
        / nullif(count_if(order_status = 'Delivered'), 0), 4)       as sla_met_rate,
    round(avg(case when order_status = 'Delivered' then minutes_to_deliver end), 2) as avg_minutes_to_deliver,
    sum(case when order_status = 'Delivered' then order_amount end) as delivered_revenue
from {{ ref('stg_order_sla') }}
group by placed_date, city
