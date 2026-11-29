-- The SCD2 payoff: batch orders grouped by the merchant's status AT THE TIME of the order,
-- not today's status. A merchant suspended on day 10 still counts as "Active" for day-3 orders.
select
    coalesce(merchant_status_at_order_time, 'Unknown') as merchant_status_at_order_time,
    count(*)                                           as orders,
    count_if(status = 'Cancelled')                     as cancelled_orders,
    round(count_if(status = 'Cancelled') / count(*), 4) as cancel_rate,
    round(sum(order_amount), 2)                        as total_order_amount
from {{ source('gold', 'fact_orders') }}
group by 1
